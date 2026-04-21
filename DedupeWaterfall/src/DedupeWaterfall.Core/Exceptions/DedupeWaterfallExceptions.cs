namespace DedupeWaterfall.Core.Exceptions;

public class DedupeWaterfallException : Exception
{
    public DedupeWaterfallException(string message) : base(message) { }
    public DedupeWaterfallException(string message, Exception innerException)
        : base(message, innerException) { }
}

public class LenderApiException : DedupeWaterfallException
{
    public int LenderId { get; }
    public int? StatusCode { get; }

    public LenderApiException(int lenderId, string message, int? statusCode = null)
        : base(message)
    {
        LenderId = lenderId;
        StatusCode = statusCode;
    }

    public LenderApiException(int lenderId, string message, Exception innerException, int? statusCode = null)
        : base(message, innerException)
    {
        LenderId = lenderId;
        StatusCode = statusCode;
    }
}

public class ConfigurationException : DedupeWaterfallException
{
    public ConfigurationException(string message) : base(message) { }
    public ConfigurationException(string message, Exception innerException)
        : base(message, innerException) { }
}
