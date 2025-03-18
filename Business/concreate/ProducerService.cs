using Business.abstracts;
using Business.concreate.Json;
using Confluent.Kafka;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
using Microsoft.Extensions.Configuration;
using Newtonsoft.Json;
using ServiceStack.Text;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;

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
                    Acks = Acks.All,//none yapılmıştı
                    MessageTimeoutMs = 5000,   // Mesajın Kafka tarafından işlenme süresi (5 saniye)
                    RequestTimeoutMs = 5000,   // Kafka'ya istek zaman aşımı (5 saniye)
                    SocketTimeoutMs = 5000,    // Ağ (TCP) zaman aşımı (5 saniye)
                    RetryBackoffMs = 1000,     // Hata sonrası yeniden deneme süresi (1 saniye)
                    EnableIdempotence = true,  // Mesajların çift gönderilmesini önler (Güvenli aktarım)
                    EnableDeliveryReports = true,  // Teslimat raporlarını al
                    DeliveryReportFields = "status", // Yalnızca durum bilgisini al
                    LingerMs = 5,
                    BatchSize = 1024*1024,
                 
                    

                };
                _producer = new ProducerBuilder<Null, BaseLogDTO>(producerconfig).SetValueSerializer(new KafkaMessageSerializer()).Build();
                //_producer = new ProducerBuilder<Null, string>(producerconfig).Build();
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                Console.WriteLine("bir hata olustu");
            }
        }

        //public Task ProduceAsync(string topic, BaseLogDTO baseLogDTO)
        //{

        //    var kafkaMessage = new Message<Null, BaseLogDTO>
        //    {
        //        Value = baseLogDTO
        //    };

        //    _producer.ProduceAsync(topic, kafkaMessage);
        //    return Task.CompletedTask;
        //}

        //public async Task ProduceAsync(string topic, BaseLogDTO baseLogDTO)
        //{
        //    try
        //    {
        //        var kafkaMessage = new Message<Null, BaseLogDTO>
        //        {
        //            Value = baseLogDTO
        //        };

        //        // Mesajın gönderilmesini bekliyoruz
        //        await _producer.ProduceAsync(topic, kafkaMessage);

        //        // Gerekirse burada işlem başarılı olduğunda bir işlem yapılabilir
        //        Console.WriteLine($"Message sent to topic {topic} successfully.");
        //    }
        //    catch (Exception ex)
        //    {
        //        // Hata durumunda yapılacak işlemler
        //        Console.WriteLine($"Error occurred while sending message to Kafka: {ex.Message}");
        //        // İsterseniz buraya loglama veya hata bildirimi ekleyebilirsiniz.
        //    }
        //}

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