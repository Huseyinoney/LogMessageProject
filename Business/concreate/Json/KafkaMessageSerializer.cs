using Confluent.Kafka;
using DataAccess.Dto;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace Business.concreate.Json
{
    public class KafkaMessageSerializer : ISerializer<ProducerDto>, IDeserializer<ProducerDto>
    {
        public byte[] Serialize(ProducerDto data, SerializationContext context)
        {
            var jsonString = JsonSerializer.Serialize(data);
            return Encoding.UTF8.GetBytes(jsonString);
        }

        public ProducerDto Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
        {
            var jsonString = Encoding.UTF8.GetString(data);
            return JsonSerializer.Deserialize<ProducerDto>(jsonString);
        }
    }

}