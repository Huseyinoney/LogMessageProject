using Business.abstracts;
using DataAccess.Dto;
namespace WebAPI.APIBackgroundService
{
    public class ProducerRequest : BackgroundService
    {
        private readonly HttpClient client = new();
        int i = 1;
        Random random = new Random();
        ProducerDto producerDto = new();
        List<string> topic, randValue, randType;
        int randInt, randIntValue, randIntMessageValue;
        readonly string url = "http://10.3.156.75:5043/api/Producer";
        private readonly ISaveService saveService;
        public ProducerRequest(ISaveService saveService, HttpClient client)
        {
            this.saveService = saveService;
            this.client = client;
            topic = ["firstTopic", "secondTopic", "thirdTopic"];
            randValue = ["MessageText1", "Lorem Ipsum is simply dummy text of the printing and typesetting industry. Lorem Ipsum has been the industry's standard dummy text ever since the 1500s, when an unknown printer took a galley of type and scrambled it to make a type specimen book. It has survived not only five centuries, but also the leap into electronic typesetting, remaining essentially unchanged. It was popularised in the 1960s with the release of Letraset sheets containing Lorem Ipsum passages, and more recently with desktop publishing software like Aldus PageMaker including versions of Lorem Ipsum", "türkçeÖİÜ"];
            randType = ["hata", "uyarı", "alarm","bilgi"];
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            //DateTime startTimeSecond = DateTime.Now;
            // await saveService.SaveToTextFile(Convert.ToString(DateTime.Now));
            //using (var periodicTimer = new PeriodicTimer(TimeSpan.FromSeconds(0.001)))
            // while (/*await periodicTimer.WaitForNextTickAsync(stoppingToken) && */Math.Abs((startTimeSecond - DateTime.Now).Seconds) < 10)
            while (!stoppingToken.IsCancellationRequested)
            {
                //Console.WriteLine(Math.Abs((startTimeSecond - DateTime.Now).Seconds));
                try
                {
                    //await Task.Delay(1, stoppingToken);
                     randInt = random.Next(0, 3);
                     randIntValue = random.Next(0, 4);
                     randIntMessageValue = random.Next(0, 3);
                     producerDto.topic = topic[randInt];

                     producerDto.type = randType[randIntValue];
                     producerDto.message = producerDto.topic + " " + randValue[randIntMessageValue] +Convert.ToString(i);
                    
                   /* producerDto.topic = "firstTopic";
                    producerDto.message = "firstTopic Message";
                    producerDto.type = "Uyarı";*/

                    producerDto.id = i;

                    HttpResponseMessage response = await client.PostAsJsonAsync(url, producerDto);
                    //Console.WriteLine(response);

                    if (response.IsSuccessStatusCode)
                    {
                        Console.WriteLine(response.StatusCode);
                        //Console.WriteLine(i);
                        i += 1;
                    }
                }
                catch (Exception err)
                {
                    await Task.Delay(1000, stoppingToken);
                    Console.WriteLine("catch çalıştı");
                    Console.WriteLine(err);
                }
            }
            //await saveService.SaveToTextFile("Toplam Mesaj Sayısı", Convert.ToString(i - 1));
            //saveService.CloseWriter();
        }
    }
}
