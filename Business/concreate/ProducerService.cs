using Business.abstracts;
using Business.concreate.Json;
using Confluent.Kafka;
using DataAccess.Dto;
using Microsoft.Extensions.Configuration;
using ServiceStack.Text;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;

namespace Business.concreate
{
    public class ProducerService : IProducerService
    {
        private readonly IConfiguration _configuration;
        private readonly IProducer<Null, ProducerDto> _producer;

        public ProducerService(IConfiguration configuration)
        {
            try
            {
                _configuration = configuration;
                var producerconfig = new ProducerConfig
                {
                    BootstrapServers = _configuration["Kafka:BootstrapServers"],
                    Acks = Acks.All,//none yapılmıştı

                };
                _producer = new ProducerBuilder<Null, ProducerDto>(producerconfig).SetValueSerializer(new KafkaMessageSerializer()).Build();
            }
            catch (Exception ex)
            {
                Console.WriteLine(ex.ToString());
                Console.WriteLine("bir hata olustu");
            }
        }
        public Task ProduceAsync(string topic, ProducerDto producerDto)
        {
            var kafkaMessage = new Message<Null, ProducerDto> { Value = producerDto };
            _producer.ProduceAsync(topic, kafkaMessage);
            return Task.CompletedTask;
        }
    }
}
