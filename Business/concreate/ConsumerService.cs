using Business.abstracts;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace Business.concreate
{
    public class ConsumerService : IConsumerService
    {
        private readonly IConfiguration _configuration;
        private IConsumer<Ignore, string> _consumer;
        private readonly ConsumerConfig _consumerConfig;
        private List<string> messages = [];
        string ln;

        public ConsumerService(IConfiguration configuration)
        {
            _configuration = configuration;
            _consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _configuration["Kafka:BootstrapServers"],
                GroupId = "ConsumerGroup",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnablePartitionEof = true,
            };
        }
       /* public List<string> ConsumerFromText()
        {
             StreamReader reader = new StreamReader("D:\\KafkaLog\\readme.txt");

            // "D:\\KafkaLog\\readme.txt"
            while ((ln = reader.ReadLine()) != null)
            {
                //Console.WriteLine(ln);
                messages.Add(ln);
            }
            reader.Close();
            return messages;

        }*/
        public List<string> ConsumerAsync()
        {
            List<string> topics = [
                "firstTopic","secondTopic","thirdTopic"
                ];
            try
            {
                _consumer = new ConsumerBuilder<Ignore, string>(_consumerConfig).Build();
                _consumer.Subscribe(topics);
                while (true)
                {
                    var consumeResult = _consumer.Consume();

                    if (consumeResult != null && consumeResult.IsPartitionEOF == false)
                    {

                        messages.Add(consumeResult.Message.Value);
                        _consumer.Commit();


                    }
                    else
                    {
                        _consumer.Close();
                        _consumer.Dispose();
                        break;
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error: {ex}");
            }
            //return BubbleSort(messages);
            //Quick_Sort(messages, 0, messages.Count() - 1);
            return messages;
        }
        //BubbleSort sıralama algoritması yüksek rangelerde yavaşlık
        public static List<string> BubbleSort(List<string> array)
        {
            string hold;
            for (int x = 0; x < array.Count(); x++)
                for (int y = 0; y < array.Count() - 1; y++)
                {
                    if (Convert.ToInt32(array[y].Split(" ")[3]) > Convert.ToInt32(array[y + 1].Split(" ")[3]))
                    {
                        hold = array[y + 1];
                        array[y + 1] = array[y];
                        array[y] = hold;
                    }
                }
            return array;
        }

        //sıralama algoritması Quick_Sort 
        private void Quick_Sort(List<string> arr, int left, int right)
        {

            if (left < right)
            {
                int pivot = Partition(arr, left, right);

                if (pivot > 1)
                {
                    Quick_Sort(arr, left, pivot - 1);
                }
                if (pivot + 1 < right)
                {
                    Quick_Sort(arr, pivot + 1, right);
                }
            }
        }
        private int Partition(List<string> arr, int left, int right)
        {
            int pivot = Convert.ToInt32(arr[left].Split(" ")[3]);

            while (true)
            {

                while (Convert.ToInt32(arr[left].Split(" ")[3]) < pivot)
                {
                    left++;
                }

                while (Convert.ToInt32(arr[right].Split(" ")[3]) > pivot)
                {
                    right--;
                }

                if (left < right)
                {
                    if (arr[left].Split(" ")[3] == arr[right].Split(" ")[3]) return right;

                    string hold = arr[left];
                    arr[left] = arr[right];
                    arr[right] = hold;
                }
                else
                {
                    return right;
                }
            }
        }
    }
}