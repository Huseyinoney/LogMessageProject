using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Business.abstracts
{
    public interface IKafkaTopicValidator
    {
        bool IsValidKafkaTopicName(string topicName, out string errorMessage);
    }
}
