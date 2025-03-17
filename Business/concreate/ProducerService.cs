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
        //    var kafkaMessage = new Message<Null, BaseLogDTO> { Value = baseLogDTO };
        //    _producer.ProduceAsync(topic, kafkaMessage);
        //    return Task.CompletedTask;
        //}
        public Task ProduceAsync(string topic, BaseLogDTO baseLogDTO)
        {

            var kafkaMessage = new Message<Null, BaseLogDTO>
            {
                Value = baseLogDTO
            };

            _producer.ProduceAsync(topic, kafkaMessage);
            return Task.CompletedTask;
        }


    }
}
