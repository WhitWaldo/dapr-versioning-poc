using Dapr.Workflow;
using Microsoft.Extensions.Logging;

namespace WorkflowSpaghetti.SeparateFilesApproach;

/// <summary>
/// Represents the initial version of a fictional legal document processing workflow.
/// </summary>
public sealed partial class LegalDocumentProcessingWorkflow : Workflow<LegalDocumentProcessingWorkflowInput, int>
{
	public override async Task<int> RunAsync(WorkflowContext context, LegalDocumentProcessingWorkflowInput input)
	{
		var logger = context.CreateReplaySafeLogger<LegalDocumentProcessingWorkflow>();
		LogOperationStart(logger, input.UploadBlob);

		try
		{
			// Determine if this is a scanned image
			var workingBlobUrl = input.UploadBlob;
			var isScannedImage = await context.CallActivityAsync<bool>(nameof(IsScannedImage), workingBlobUrl);

			if (isScannedImage)
			{
				// OCR to produce text
				workingBlobUrl = await context.CallActivityAsync<string>(nameof(OcrImageToText), workingBlobUrl);
				LogExtractOcrPerformed(logger);
			}

			// Language detection
			var language = await context.CallActivityAsync<string>(nameof(LanguageDetection), workingBlobUrl);
			LogLanguageDetected(logger, language);

			// Extract named entities
			var entities = await context.CallActivityAsync<NamedEntities>(nameof(ExtractNamedEntities),
				new NamedEntitiesInput(workingBlobUrl, language));
			LogEntityExtraction(logger, entities.Parties.Count, entities.Dates.Count);

			// Perform keyword-based classification
			var classification = await context.CallActivityAsync<ClassificationResult>(
				nameof(PerformKeywordClassification),
				new KeywordClassificationInput(entities, language, workingBlobUrl));
			LogPerformedClassification(logger, classification.Classification, classification.Confidence);

			if (classification.Confidence > 0.85)
			{
				// High confidence - store in database
				LogHighConfidence(logger, classification.Confidence);
				await context.CallActivityAsync(nameof(PersistToDatabase),
					new PersistToDatabaseInput(classification.Classification, classification.Confidence, language,
						entities, workingBlobUrl, input.UploadBlob));
			}
			else
			{
				// Push data out to external system to prompt for human review
				LogLowConfidence(logger, classification.Confidence);
				await context.CallActivityAsync(nameof(QueueForHumanReview),
					new QueueForHumanReviewInput(classification.Classification, classification.Confidence, language,
						entities, workingBlobUrl, input.UploadBlob));
				var isApproved = await context.WaitForExternalEventAsync<bool>("DocumentHumanReviewApproval");
				LogReceivedHumanReview(logger, isApproved);

				if (isApproved)
				{
					await context.CallActivityAsync(nameof(PersistToDatabase),
						new PersistToDatabaseInput(classification.Classification, classification.Confidence, language,
							entities, workingBlobUrl, input.UploadBlob));
				}
			}
			
			LogOperationSuccess(logger, input.UploadBlob, classification.Classification, classification.Confidence);
		}
		catch (Exception ex)
		{
			LogOperationFailure(logger, ex);
			throw;
		}
	}

	[LoggerMessage(LogLevel.Information, "Starting document classification processing workflow for input '{RawBlobUrl}'")]
	private static partial void LogOperationStart(ILogger logger, string rawBlobUrl);

	[LoggerMessage(LogLevel.Information, "Extracting text from image using OCR")]
	private static partial void LogExtractOcrPerformed(ILogger logger);

	[LoggerMessage(LogLevel.Information, "Document recognized as having language '{Language}'")]
	private static partial void LogLanguageDetected(ILogger logger, string language);

	[LoggerMessage(LogLevel.Information, "Extracted {PartyCount} parties and {DateCount} dates from document")]
	private static partial void LogEntityExtraction(ILogger logger, int partyCount, int dateCount);

	[LoggerMessage(LogLevel.Information,
		"Performed keyword classification with result '{Classification}' and confidence '{Confidence}")]
	private static partial void LogPerformedClassification(ILogger logger, string classification, double confidence);

	[LoggerMessage(LogLevel.Information, "High confidence classification result with confidence '{Confidence}'")]
	private static partial void LogHighConfidence(ILogger logger, double confidence);

	[LoggerMessage(LogLevel.Information, "Low confidence classification result with confidence '{Confidence}'")]
	private static partial void LogLowConfidence(ILogger logger, double confidence);

	[LoggerMessage(LogLevel.Information, "Received human review approval: {IsApproved}")]
	private static partial void LogReceivedHumanReview(ILogger logger, bool isApproved);

	[LoggerMessage(LogLevel.Information,
		"Successfully processed document in classification workflow from '{RawBlobUrl}' with classification '{Classification}' and confidence '{Confidence}'")]
	private static partial void LogOperationSuccess(ILogger logger, string rawBlobUrl, string classification, double confidence);

	[LoggerMessage(LogLevel.Error, "Failed to successfully process document in classification workflow")]
	private static partial void LogOperationFailure(ILogger logger, Exception ex);
}

