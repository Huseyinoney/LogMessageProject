using Business.abstracts;
using Business.concreate.Json;
using Confluent.Kafka;
using DataAccess.Dto.BaseLog;
using Microsoft.Extensions.Configuration;

namespace Business.concreate
{
    public class ProducerService : IProducerService
    {
        private readonly IConfiguration _configuration;
        private readonly IProducer<Null, BaseLogDTO> _producer;

        public ProducerService(IConfiguration configuration)
        {
            try
            {
                _configuration = configuration;
                var producerconfig = new ProducerConfig
                {
                    BootstrapServers = _configuration["Kafka:BootstrapServers"],
                    Acks = Acks.Leader,//none yapılmıştı
                    MessageTimeoutMs = 5000,   // Mesajın Kafka tarafından işlenme süresi (300 Msaniye)
                    RequestTimeoutMs = 1000,   // Kafka'ya istek zaman aşımı (300 Msaniye)
                    SocketTimeoutMs = 1000,    // Ağ (TCP) zaman aşımı (300 Msaniye)
                    RetryBackoffMs = 500,     // Hata sonrası yeniden deneme süresi (500 Msaniye)
                    EnableIdempotence = false,  // Mesajların çift gönderilmesini önler (Güvenli aktarım)
                    EnableDeliveryReports = true,  // Teslimat raporlarını al
                    DeliveryReportFields = "status", // Yalnızca durum bilgisini al
                    LingerMs = 5,
                    BatchSize = 1024 * 1024,
                    CompressionType = CompressionType.Snappy

                };

                _producer = new ProducerBuilder<Null, BaseLogDTO>(producerconfig).SetValueSerializer(new KafkaMessageSerializer()).Build();
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                Console.WriteLine("bir hata olustu");
            }
        }

        public async Task<bool> ProduceAsync(string topic, BaseLogDTO baseLogDTO)
        {
            try
            {
                var kafkaMessage = new Message<Null, BaseLogDTO>
                {
                    Value = baseLogDTO
                };

                var deliveryReport = await _producer.ProduceAsync(topic, kafkaMessage);

                // Mesaj başarılı bir şekilde gönderildi mi kontrol et
                if (deliveryReport.Status == PersistenceStatus.Persisted)
                {

                    return true;
                }
                return false;
            }
            catch (Exception ex)
            {
                // Hata durumunda false döner
                Console.WriteLine($"Kafka'ya gönderim hatası: {ex.Message}");
                return false;
            }
        }
    }
}