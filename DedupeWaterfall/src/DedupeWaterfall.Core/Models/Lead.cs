namespace DedupeWaterfall.Core.Models;

public class Lead
{
    public long LeadId { get; set; }
    public string GuserId { get; set; } = string.Empty;
    public string Mobile { get; set; } = string.Empty;
    public string? Pan { get; set; }
    public string? FullName { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}
