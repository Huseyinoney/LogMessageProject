//using Business.abstracts;
//using Confluent.Kafka;
//using Microsoft.Extensions.Configuration;

//namespace Business.concreate
//{
//    public class KafkaMetadataService : IKafkaMetadataService
//    {
//        private readonly IAdminClient _adminClient;
//        private readonly IConfiguration _configuration;

//        public KafkaMetadataService(IConfiguration configuration)
//        {
//            try
//            {
//                _configuration = configuration;
//                var config = new AdminClientConfig { BootstrapServers = _configuration["Kafka:BootstrapServers"] };
//                _adminClient = new AdminClientBuilder(config).Build();
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"Kafka AdminClient oluşturulurken hata oluştu: {ex.Message}");
//            }
//        }

//        public bool IsKafkaAlive()
//        {
//            if (_adminClient is null)
//            {
//                Console.WriteLine("Kafka AdminClient başlatılamadı.");
//                return false;
//            }
//            try
//            {
//                var metadata = _adminClient.GetMetadata(TimeSpan.FromSeconds(2));

//                // Eğer en az bir broker aktifse Kafka çalışıyor kabul edelim
//                if (metadata.Brokers.Any())
//                {
//                    Console.WriteLine($"Kafka çalışıyor! Aktif broker sayısı: {metadata.Brokers.Count}");
//                    return true;
//                }
//                else
//                {
//                    Console.WriteLine("Kafka brokerları bulunamadı.");
//                    return false;
//                }
//            }
//            catch (KafkaException ex)
//            {
//                Console.WriteLine($"Kafka hatası: {ex.Error.Reason}");
//                return false;
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"Beklenmeyen hata oluştu: {ex.Message}");
//                return false;
//            }
//        }
//    }
//}


using Business.abstracts;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace Business.concreate
{
    public class KafkaMetadataService : IKafkaMetadataService, IDisposable
    {
        private readonly IAdminClient _adminClient;

        public KafkaMetadataService(IConfiguration configuration)
        {
            var bootstrapServers = configuration["Kafka:BootstrapServers"];

            if (string.IsNullOrWhiteSpace(bootstrapServers))
                throw new InvalidOperationException(
                    "Kafka:BootstrapServers yapılandırması bulunamadı.");

            var config = new AdminClientConfig
            {
                BootstrapServers = bootstrapServers
            };

            _adminClient = new AdminClientBuilder(config).Build();
        }

        public bool IsKafkaAlive()
        {
            try
            {
                var metadata = _adminClient.GetMetadata(
                    TimeSpan.FromSeconds(2));

                return metadata.Brokers.Any();
            }
            catch (KafkaException)
            {
                return false;
            }
            catch (Exception)
            {
                return false;
            }
        }

        public void Dispose()
        {
            _adminClient.Dispose();
        }
    }
}
