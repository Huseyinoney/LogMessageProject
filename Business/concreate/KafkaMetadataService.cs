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
//                Console.WriteLine(ex.ToString());
//                Console.WriteLine("bir hata olustu");
//            }
//        }

//        public bool IsKafkaAlive()
//        {
//            if (_adminClient is null)
//            {
//                Console.WriteLine("Kafka AdminClient could not be initialized.");
//                return false;
//            }
//            try
//            {
//                // Kafka'dan metadata almayı deniyoruz
//                var metadata = _adminClient.GetMetadata(TimeSpan.FromSeconds(5));

//                // Eğer metadata başarılı bir şekilde alındıysa, Kafka çalışıyor demektir
//                Console.WriteLine("Kafka is up and running!");

//                return true; // Kafka ayakta
//            }
//            catch (KafkaException ex)
//            {
//                Console.WriteLine($"Kafka error occurred: {ex.Error.Reason}");
//                return false; // Kafka hata verdi, çalışmıyor
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"Unexpected error occurred: {ex.Message}");
//                return false; // Diğer hatalar
//            }
//        }
//    }
//}

using Business.abstracts;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace Business.concreate
{
    public class KafkaMetadataService : IKafkaMetadataService
    {
        private readonly IAdminClient _adminClient;
        private readonly IConfiguration _configuration;

        public KafkaMetadataService(IConfiguration configuration)
        {
            try
            {
                _configuration = configuration;
                var config = new AdminClientConfig { BootstrapServers = _configuration["Kafka:BootstrapServers"] };
                _adminClient = new AdminClientBuilder(config).Build();
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Kafka AdminClient oluşturulurken hata oluştu: {ex.Message}");
            }
        }

        public bool IsKafkaAlive()
        {
            if (_adminClient is null)
            {
                Console.WriteLine("Kafka AdminClient başlatılamadı.");
                return false;
            }
            try
            {
                var metadata = _adminClient.GetMetadata(TimeSpan.FromSeconds(2));

                // Eğer en az bir broker aktifse Kafka çalışıyor kabul edelim
                if (metadata.Brokers.Any())
                {
                    Console.WriteLine($"Kafka çalışıyor! Aktif broker sayısı: {metadata.Brokers.Count}");
                    return true;
                }
                else
                {
                    Console.WriteLine("Kafka brokerları bulunamadı.");
                    return false;
                }
            }
            catch (KafkaException ex)
            {
                Console.WriteLine($"Kafka hatası: {ex.Error.Reason}");
                return false;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Beklenmeyen hata oluştu: {ex.Message}");
                return false;
            }
        }
    }
}

