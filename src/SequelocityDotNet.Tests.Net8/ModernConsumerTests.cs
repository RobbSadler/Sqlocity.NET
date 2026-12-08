using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Data.SqlClient;
using NUnit.Framework;

namespace SequelocityDotNet.Tests.Net8
{
    [TestFixture]
    public class ModernConsumerTests
    {
        [Test]
        public void Can_Create_A_SqlServer_DatabaseCommand_And_Inject_Application_Name()
        {
            const string connectionString = "Server=(local);Database=master;Trusted_Connection=True;";

            var databaseCommand = Sequelocity.GetDatabaseCommandForSqlServer( connectionString, "Net8ConsumerTests" );

            Assert.NotNull( databaseCommand );
            Assert.That( databaseCommand.DbCommand.Connection, Is.TypeOf<SqlConnection>() );
            Assert.That( databaseCommand.DbCommand.Connection.ConnectionString.Contains( "Application Name=Net8ConsumerTests" ) );
        }

        [Test]
        public void DynamicDictionary_Remains_Case_Insensitive_In_A_Modern_Runtime()
        {
            dynamic obj = new DynamicDictionary();

            obj.FirstName = "Clark";

            Assert.That( obj.FIRSTNAME == "Clark" );
            Assert.That( obj.firstname == "Clark" );
            Assert.That( obj.fIrStNaMe == "Clark" );
        }

        [Test]
        public void Can_Map_A_DataRecord_To_A_Strongly_Typed_Object()
        {
            var dataRecord = new TestDataRecord( new List<KeyValuePair<string, object>>
            {
                new KeyValuePair<string, object>( "SuperHeroId", 1 ),
                new KeyValuePair<string, object>( "SuperHeroName", "Superman" )
            } );

            var superHero = dataRecord.Map<SuperHero>();

            Assert.That( superHero.SuperHeroId == 1 );
            Assert.That( superHero.SuperHeroName == "Superman" );
        }

        [Test]
        public void Can_Generate_A_Parameterized_Insert_Command()
        {
            var customer = new Customer
            {
                FirstName = "Clark",
                LastName = "Kent",
                DateOfBirth = DateTime.Parse( "06/18/1938" )
            };

            DbCommand dbCommand = new SqlCommand();

            dbCommand = dbCommand.GenerateInsertCommand( customer, "INSERT INTO {0} ({1}) VALUES({2});", "[Customer]" );

            Assert.That( dbCommand.CommandText.Contains( "INSERT INTO [Customer]" ) );
            Assert.That( dbCommand.CommandText.Contains( "@FirstName" ) );
            Assert.That( dbCommand.CommandText.Contains( "@LastName" ) );
            Assert.That( dbCommand.CommandText.Contains( "@DateOfBirth" ) );
            Assert.That( dbCommand.Parameters.Count == 3 );
        }

        public class SuperHero
        {
            public int SuperHeroId { get; set; }
            public string SuperHeroName { get; set; }
        }

        public class Customer
        {
            public string FirstName { get; set; }
            public string LastName { get; set; }
            public DateTime DateOfBirth { get; set; }
        }

        private class TestDataRecord : IDataRecord
        {
            private readonly IList<KeyValuePair<string, object>> _keyValuePairs;

            public TestDataRecord( IList<KeyValuePair<string, object>> keyValuePairs )
            {
                _keyValuePairs = keyValuePairs;
            }

            public int FieldCount
            {
                get { return _keyValuePairs.Count; }
            }

            public string GetName( int i )
            {
                return _keyValuePairs[ i ].Key;
            }

            public object GetValue( int i )
            {
                return _keyValuePairs[ i ].Value;
            }

            public bool GetBoolean( int i ) { throw new NotImplementedException(); }
            public byte GetByte( int i ) { throw new NotImplementedException(); }
            public long GetBytes( int i, long fieldOffset, byte[] buffer, int bufferoffset, int length ) { throw new NotImplementedException(); }
            public char GetChar( int i ) { throw new NotImplementedException(); }
            public long GetChars( int i, long fieldoffset, char[] buffer, int bufferoffset, int length ) { throw new NotImplementedException(); }
            public IDataReader GetData( int i ) { throw new NotImplementedException(); }
            public string GetDataTypeName( int i ) { throw new NotImplementedException(); }
            public DateTime GetDateTime( int i ) { throw new NotImplementedException(); }
            public decimal GetDecimal( int i ) { throw new NotImplementedException(); }
            public double GetDouble( int i ) { throw new NotImplementedException(); }
            public Type GetFieldType( int i ) { throw new NotImplementedException(); }
            public float GetFloat( int i ) { throw new NotImplementedException(); }
            public Guid GetGuid( int i ) { throw new NotImplementedException(); }
            public short GetInt16( int i ) { throw new NotImplementedException(); }
            public int GetInt32( int i ) { throw new NotImplementedException(); }
            public long GetInt64( int i ) { throw new NotImplementedException(); }
            public int GetOrdinal( string name ) { throw new NotImplementedException(); }
            public string GetString( int i ) { throw new NotImplementedException(); }
            public int GetValues( object[] values ) { throw new NotImplementedException(); }
            public bool IsDBNull( int i ) { throw new NotImplementedException(); }
            public object this[ string name ] { get { throw new NotImplementedException(); } }
            public object this[ int i ] { get { throw new NotImplementedException(); } }
        }
    }
}
