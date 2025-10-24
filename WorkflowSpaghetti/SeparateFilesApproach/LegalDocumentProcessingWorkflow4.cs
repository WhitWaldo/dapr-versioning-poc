using Dapr.Workflow;
using Microsoft.Extensions.Logging;

namespace WorkflowSpaghetti.SeparateFilesApproach;

/// <summary>
/// Represents version4 of a fictional legal document processing workflow.
///
/// Changed to:
/// - If the document type is "NDA" and the classification tags indicate it's a mutual agreement, require human intervention
/// </summary>
public sealed partial class LegalDocumentProcessingWorkflow4 : Workflow<LegalDocumentProcessingWorkflowInput, int>
{
	public override async Task<int> RunAsync(WorkflowContext context, LegalDocumentProcessingWorkflowInput input)
	{
		var logger = context.CreateReplaySafeLogger<LegalDocumentProcessingWorkflow>();
		LogOperationStart(logger, input.UploadBlob);

		try
		{
			// Determine if this is a scanned image
			var workingBlobUrl = input.UploadBlob;
			var isScannedImage = await context.CallActivityAsync<bool>(nameof(IsScannedImage), new IsScannedImageInput(workingBlobUrl, input.ContentType));

			if (isScannedImage)
			{
				// OCR to produce text
				workingBlobUrl = await context.CallActivityAsync<string>(nameof(LayoutAwareImageToText), workingBlobUrl);
				LogExtractOcrPerformed(logger);
				
				// Drop the parts we don't care as much about so we're classifying on a smaller more represenative sample
				var (blobUrl, characterReductionPercentage) =
					await context.CallActivityAsync<(string, double)>(nameof(FilterToRelevantContent), workingBlobUrl);
				workingBlobUrl = blobUrl;
				LogFilteredRelevantContent(logger, characterReductionPercentage);
			}
	
			// Language detection
			var language = await context.CallActivityAsync<string>(nameof(LanguageDetection), workingBlobUrl);
			LogLanguageDetected(logger, language);
			
			// If the language isn't English, the workflow cannot process it
			if (language != "en")
			{
				throw new Exception($"Language '{language}' not supported");
			}
			
			// We don't do ML extraction anymore - too many errors
			var entities = await context.CallActivityAsync<NamedEntities>(nameof(ExtractFieldsViaRegex), new ExtractFieldsViaRegexInput(workingBlobUrl, input.DocumentType));
			LogEntityExtraction(logger, entities.Parties.Count, entities.Dates.Count);

			// Perform keyword-based classification
			var classification = await context.CallActivityAsync<ClassificationResult>(
				nameof(PerformKeywordClassification),
				new KeywordClassificationInput(entities, language, workingBlobUrl));
			LogPerformedClassification(logger, classification.Classification, classification.Confidence,
				classification.Tags == null ? "" : string.Join(", ", classification.Tags));
			
			// Difference confidence levels are needed for different types of documents
			var confidenceRequirement = input.DocumentType?.ToLowerInvariant() switch
			{
				"nda" => 0.85,
				"employment_agreement" => 0.78,
				"master_services_agreement" => 0.75,
				_ => 0.8
			};
			
			// Acquisition agreements always require human review
			if ((input.DocumentType?.ToLowerInvariant() != "acquisition_agreement" && classification.Confidence < confidenceRequirement) || input.DocumentType?.ToLowerInvariant() == "nda" && classification.Tags is not null && classification.Tags.Contains("mutual"))
			{
				// High confidence - store in database
				LogHighConfidence(logger, classification.Confidence);
				await context.CallActivityAsync(nameof(PersistToDatabase),
					new PersistToDatabaseInput(classification.Classification, classification.Confidence, language,
						entities, workingBlobUrl, input.UploadBlob, classification.Tags, input.DocumentType));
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

			return 1;
		}
		catch (Exception ex)
		{
			LogOperationFailure(logger, ex);
			throw;
		}
	}

	[LoggerMessage(LogLevel.Information, "Starting document classification processing workflow for inputs '{RawBlobUrl}'")]
	private static partial void LogOperationStart(ILogger logger, string rawBlobUrl);
	
	[LoggerMessage(LogLevel.Information, "Extracting text from image using OCR")]
	private static partial void LogExtractOcrPerformed(ILogger logger);

	[LoggerMessage(LogLevel.Information, "Filtered {characterReductionPercentage} of the characters from the originally OCR'ed text for classificiation")]
	private static partial void LogFilteredRelevantContent(ILogger logger, double characterReductionPercentage);

	[LoggerMessage(LogLevel.Information, "Document recognized as having language '{Language}'")]
	private static partial void LogLanguageDetected(ILogger logger, string language);

	[LoggerMessage(LogLevel.Information, "Extracted {PartyCount} parties and {DateCount} dates from document")]
	private static partial void LogEntityExtraction(ILogger logger, int partyCount, int dateCount);

	[LoggerMessage(LogLevel.Information,
		"Performed keyword classification with result '{Classification}' and confidence '{Confidence} with clause-level tags: '{tags}'")]
	private static partial void LogPerformedClassification(ILogger logger, string classification, double confidence, string tags = "");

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
