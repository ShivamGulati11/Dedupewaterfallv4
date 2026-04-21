namespace DedupeWaterfall.Core.Models;

public class DedupeResultCache
{
    public long CacheId { get; set; }
    public int LenderId { get; set; }
    public string GuserId { get; set; } = string.Empty;
    public string ResultStatus { get; set; } = string.Empty;
    public DateTime CreatedDate { get; set; }
    public DateTime ExpiryDate { get; set; }
}
