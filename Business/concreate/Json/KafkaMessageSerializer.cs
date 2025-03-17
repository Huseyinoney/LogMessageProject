using Confluent.Kafka;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
using Newtonsoft.Json;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace Business.concreate.Json
{
    public class KafkaMessageSerializer : ISerializer<BaseLogDTO>, IDeserializer<BaseLogDTO>
    {
        private readonly JsonSerializerSettings _settings;

        public KafkaMessageSerializer()
        {
            _settings = new JsonSerializerSettings
            {
                TypeNameHandling = TypeNameHandling.All // Alt sınıf bilgilerini ekler
            };
        }

        public byte[] Serialize(BaseLogDTO data, SerializationContext context)
        {
            //var jsonString = JsonSerializer.Serialize(data,_settings);
            var jsonString = JsonConvert.SerializeObject(data, _settings);
            return Encoding.UTF8.GetBytes(jsonString);
        }

        public BaseLogDTO Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
        {
            var jsonString = Encoding.UTF8.GetString(data);
            //return JsonSerializer.Deserialize<BaseLogDTO>(jsonString);
            return JsonConvert.DeserializeObject<BaseLogDTO>(jsonString, _settings);
        }
    }

}