namespace DedupeWaterfall.Core.Events;

public static class WaterfallEventType
{
    public const string BaseUploaded = "BaseUploaded";
    public const string LeadQueued = "LeadQueued";
    public const string DedupeHitInitiated = "DedupeHitInitiated";
    public const string DedupeApproved = "DedupeApproved";
    public const string DedupeRejected = "DedupeRejected";
    public const string WaterfallComplete = "WaterfallComplete";
    public const string Skipped5DayWindow = "Skipped5DayWindow";
    public const string MisReceived = "MisReceived";
    public const string Error = "Error";
    public const string OutsideProcessingWindow = "OutsideProcessingWindow";
    public const string RateLimitPaused = "RateLimitPaused";
}
