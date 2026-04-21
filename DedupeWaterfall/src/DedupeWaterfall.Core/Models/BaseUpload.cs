namespace DedupeWaterfall.Core.Models;

public class BaseUpload
{
    public long BaseId { get; set; }
    public string UploadName { get; set; } = string.Empty;
    public int TargetLenderId { get; set; }
    public int TotalLeads { get; set; }
    public int ValidLeads { get; set; }
    public int FailedLeads { get; set; }
    public string UploadedBy { get; set; } = string.Empty;
    public string Status { get; set; } = string.Empty;
    public string? BlobPath { get; set; }
    public DateTime UploadedAt { get; set; }
    public DateTime? CompletedAt { get; set; }
}
