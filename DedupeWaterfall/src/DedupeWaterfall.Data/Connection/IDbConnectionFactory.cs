using System.Data;

namespace DedupeWaterfall.Data.Connection;

public interface IDbConnectionFactory
{
    IDbConnection CreateConnection();
}
