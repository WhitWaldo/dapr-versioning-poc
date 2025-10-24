namespace WorkflowSpaghetti.SeparateFilesApproach;

public sealed record LegalDocumentProcessingWorkflowInput(
	string UploadBlob,
	string? Jurisdiction = null,
	string? ContentType = null,
	string? DocumentType = null);

public sealed record IsScannedImageInput(string BlobUrl, string? ContentType);

public sealed record NamedEntitiesInput(string BlobUrl, string Language);

public sealed record NamedEntities(ICollection<string> Parties, ICollection<string> Dates);

public sealed record ExtractFieldsViaRegexInput(string BlobUrl, string? DocumentType);

public sealed record KeywordClassificationInput(NamedEntities Entities, string Language, string BlobUrl);

public sealed record ClassificationResult(string Classification, double Confidence, string[]? Tags = null);

public sealed record PersistToDatabaseInput(string Classification, double Confidence, string Language, NamedEntities Entities, string ProcessedBlobUrl, string RawBlobUrl, string[]? Tags = null, string? DocumentType = null);

public sealed record QueueForHumanReviewInput(string Classification, double Confidence, string Language, NamedEntities Entities, string ProcessedBlobUrl, string RawBlobUrl);

public sealed record HumanReviewResult(bool IsApproved);