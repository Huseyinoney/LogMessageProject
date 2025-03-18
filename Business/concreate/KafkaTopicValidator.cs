using Business.abstracts;
using System.Text.RegularExpressions;

namespace Business.concreate
{
    public class KafkaTopicValidator : IKafkaTopicValidator
    {
        private static readonly Regex TopicRegex = new(@"^[a-zA-Z0-9._-]+$", RegexOptions.Compiled);

        public bool IsValidKafkaTopicName(string topicName, out string errorMessage)
        {
            errorMessage = string.Empty;

            if (string.IsNullOrWhiteSpace(topicName))
            {
                errorMessage = "Topic adı boş olamaz.";
                return false;
            }

            if (topicName.Length > 255)
            {
                errorMessage = "Topic adı 255 karakterden uzun olamaz.";
                return false;
            }

            if (topicName.StartsWith(".") || topicName.StartsWith("_"))
            {
                errorMessage = "Topic adı '.' veya '_' ile başlayamaz.";
                return false;
            }

            if (!TopicRegex.IsMatch(topicName))
            {
                errorMessage = "Topic adı sadece harfler, rakamlar, nokta (.), alt çizgi (_) ve tire (-) içerebilir.";
                return false;
            }

            return true;
        }
    }
}
