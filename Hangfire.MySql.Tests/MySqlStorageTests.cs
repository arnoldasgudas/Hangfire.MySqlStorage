using System;
using System.Linq;
using System.Transactions;
using Xunit;

namespace Hangfire.MySql.Tests
{
    public class MySqlStorageTests : IClassFixture<TestDatabaseFixture>
    {
        private readonly MySqlStorageOptions _options;

        public MySqlStorageTests()
        {
            _options = new MySqlStorageOptions { PrepareSchemaIfNecessary = false };
        }

        [Fact]
        public void Ctor_ThrowsAnException_WhenConnectionStringIsNull()
        {
            var exception = Assert.Throws<ArgumentNullException>(
                () => new MySqlStorage((string)null, new MySqlStorageOptions()));

            Assert.Equal("connectionString", exception.ParamName);
        }

        [Fact]
        public void Ctor_ThrowsAnException_WhenOptionsValueIsNull()
        {
            var exception = Assert.Throws<ArgumentNullException>(
                () => new MySqlStorage("hello", null));

            Assert.Equal("storageOptions", exception.ParamName);
        }

        [Fact, CleanDatabase]
        public void Ctor_CanCreateSqlServerStorage_WithExistingConnection()
        {
            using (var connection = ConnectionUtils.CreateConnection())
            {
                var storage = new MySqlStorage(connection, _options);

                Assert.NotNull(storage);
            }
        }

        [Fact, CleanDatabase]
        public void GetConnection_ReturnsNonNullInstance()
        {
            var storage = CreateStorage();
            using (var connection = (MySqlStorageConnection)storage.GetConnection())
            {
                Assert.NotNull(connection);
            }
        }

        [Fact, CleanDatabase]
        public void GetComponents_ReturnsAllNeededComponents()
        {
            var storage = CreateStorage();

            var components = storage.GetComponents();

            var componentTypes = components.Select(x => x.GetType()).ToArray();
            Assert.Contains(typeof(ExpirationManager), componentTypes);
        }

        [Fact, CleanDatabase(isolationLevel: IsolationLevel.ReadUncommitted)]
        public void GetMonitoringApi_ReturnsNonNullInstance()
        {
            var storage = CreateStorage();
            var api = storage.GetMonitoringApi();
            Assert.NotNull(api);
        }

        [Theory]
        [InlineData("Server=db;Database=hangfire;Password=secret")]
        [InlineData("Server=db;Database=hangfire;Password=secret; ")]
        [InlineData("Server=db;Database=hangfire;Password=")]
        [InlineData("Server=db;Database=hangfire;Password='a;b'")]
        [InlineData("Host=db;Initial Catalog=hangfire;Password=secret")]
        public void ToString_ReturnsServerAndDatabase(string connectionString)
        {
            var storage = new MySqlStorage(connectionString, _options);

            Assert.Equal("Server: db@hangfire", storage.ToString());
        }

        [Fact]
        public void ToString_ReturnsMessage_WhenConnectionStringIsInvalid()
        {
            var storage = new MySqlStorage("Server=db;Unknown Option=1", _options);

            Assert.Equal("<Connection string can not be parsed>", storage.ToString());
        }

        private MySqlStorage CreateStorage()
        {
            return new MySqlStorage(
                ConnectionUtils.GetConnectionString(),
                _options);
        }
    }
}
