using Dapr.Workflow;
using Microsoft.Extensions.Logging;
using WorkflowSpaghetti.SeparateFilesApproach;

namespace WorkflowSpaghetti.InlineApproach;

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

			var imageHandlingVersions = await context.GetBranchVersionAsync("file-handling", 1, 2);
			bool isScannedImage;
			switch (imageHandlingVersions)
			{
				case 1:
					isScannedImage = await context.CallActivityAsync<bool>(nameof(IsScannedImage), workingBlobUrl);
					break;
				default:
					isScannedImage = await context.CallActivityAsync<bool>(nameof(IsScannedImage2),
						new IsScannedImageInput(input.UploadBlob, input.ContentType));
					break;
			}
			
			if (isScannedImage)
			{
				var branchVersion = await context.GetBranchVersionAsync("input-data", 1, 2);
				switch (branchVersion)
				{
					case 1:
						// OCR to produce text
						workingBlobUrl = await context.CallActivityAsync<string>(nameof(OcrImageToText), workingBlobUrl);
						break;
					case 2:
						// OCR to produce text
						workingBlobUrl = await context.CallActivityAsync<string>(nameof(LayoutAwareImageToText), workingBlobUrl);
						LogExtractOcrPerformed(logger);
				
						// Drop the parts we don't care as much about so we're classifying on a smaller more represenative sample
						var (blobUrl, characterReductionPercentage) =
							await context.CallActivityAsync<(string, double)>(nameof(FilterToRelevantContent), workingBlobUrl);
						workingBlobUrl = blobUrl;
						LogFilteredRelevantContent(logger, characterReductionPercentage);
						break;
				}
			}

			// Language detection
			var language = await context.CallActivityAsync<string>(nameof(LanguageDetection), workingBlobUrl);
			LogLanguageDetected(logger, language);

			var languageVersions = await context.GetBranchVersionsAsync("language", 1, 2);
			switch (languageVersions)
			{
				case 1:
					break;
				case 2:
					// If the language isn't English, the workflow cannot process it
					if (language != "en")
					{
						throw new Exception($"Language '{language}' not supported");
					}
					break;
			}

			var entityExtractVersions = await context.GetBranchVersionsAsync("entity-extraction", 1, 2);
			NamedEntities entities;
			switch (entityExtractVersions)
			{
				case 1:
					// Extract named entities
					entities = await context.CallActivityAsync<NamedEntities>(nameof(ExtractNamedEntities),
						new NamedEntitiesInput(workingBlobUrl, language));
					break;
				default:
					entities = await context.CallActivityAsync<NamedEntities>(nameof(ExtractFieldsViaRegex), new ExtractFieldsViaRegexInput(workingBlobUrl, input.DocumentType));
					break;
			}
			
			LogEntityExtraction(logger, entities.Parties.Count, entities.Dates.Count);
			
			// Perform keyword-based classification
			var classification = await context.CallActivityAsync<ClassificationResult>(
				nameof(PerformKeywordClassification),
				new KeywordClassificationInput(entities, language, workingBlobUrl));
			LogPerformedClassification(logger, classification.Classification, classification.Confidence);

			var confidenceBranchVersions = await context.GetBranchVersionsAsync("confidence-threshold", 1, 3);
			double confidenceThreshold;
			switch (confidenceBranchVersions)
			{
				case 1:
					confidenceThreshold = 0.85;
					break;
				case 2:
					confidenceThreshold = 0.82;
					break;
				default:
					// Difference confidence levels are needed for different types of documents
					confidenceThreshold = input.DocumentType?.ToLowerInvariant() switch
					{
						"nda" => 0.85,
						"employment_agreement" => 0.78,
						"master_services_agreement" => 0.75,
						_ => 0.8
					};
					break;
			}
			
			var reviewStandardVersions = await context.GetBranchVersionsAsync("review-standards", 1, 3);
			bool requiresHumanReview;
			switch (reviewStandardVersions)
			{
				case 1:
					requiresHumanReview = classification.Confidence < confidenceThreshold;
					break;
				case 2: 
					requiresHumanReview = input.DocumentType?.ToLowerInvariant() == "acquisition_agreement" ||
					                      classification.Confidence < confidenceThreshold;
					break;
				default: //3
					requiresHumanReview = input.DocumentType?.ToLowerInvariant() == "nda" 
					                      && classification.Tags is not null 
					                      && classification.Tags.Contains("mutual");
					break;
			}

			if (!requiresHumanReview)
			{
				// High confidence - store in database
				LogHighConfidence(logger, classification.Confidence);
				await context.CallActivityAsync(nameof(PersistToDatabase),
					new PersistToDatabaseInput(classification.Classification, classification.Confidence, language,
						entities, workingBlobUrl, input.UploadBlob, classification.Tags ?? null));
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

	[LoggerMessage(LogLevel.Information, "Starting document classification processing workflow for input '{RawBlobUrl}'")]
	private static partial void LogOperationStart(ILogger logger, string rawBlobUrl);

	[LoggerMessage(LogLevel.Information, "Document recognized as having language '{Language}'")]
	private static partial void LogLanguageDetected(ILogger logger, string language);
	
	[LoggerMessage(LogLevel.Information, "Extracting text from image using OCR")]
	private static partial void LogExtractOcrPerformed(ILogger logger);
	
	[LoggerMessage(LogLevel.Information, "Filtered {characterReductionPercentage} of the characters from the originally OCR'ed text for classificiation")]
	private static partial void LogFilteredRelevantContent(ILogger logger, double characterReductionPercentage);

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