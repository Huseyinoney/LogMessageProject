//using Business.abstracts;
//using DataAccess.Dto.BaseLog;

//namespace WebAPI.APIBackgroundService
//{
//    public class BlockingCollectionBackgroundService : BackgroundService
//    {
//        private readonly IBlockingCollection<BaseLogDTO> queue;
//        private readonly IProducerService producerService;
//        private readonly IKafkaMetadataService kafkaMetadataService;
//        private bool kafkaIsConnected = false;

//        public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue, IProducerService producerService, IKafkaMetadataService kafkaMetadataService)
//        {
//            this.queue = queue;
//            this.producerService = producerService;
//            this.kafkaMetadataService = kafkaMetadataService;
//        }

//        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
//        {
//            await CheckKafkaConnection(stoppingToken); // İlk bağlantıyı kontrol et

//            while (!stoppingToken.IsCancellationRequested)
//            {
//                if (!kafkaIsConnected)
//                {
//                    Console.WriteLine("⚠️ Kafka bağlantısı kaybedildi. Tekrar bağlanmayı deniyorum...");
//                    await CheckKafkaConnection(stoppingToken); // Koparsa tekrar bağlan

//                    if (!kafkaIsConnected)
//                    {
//                        Console.WriteLine("Tekrar Bağlanmayı 1 dakika sonra deneyecek");
//                        await Task.Delay(60000);

//                    }
//                }

//                if (kafkaIsConnected)
//                {
//                    try
//                    {
//                        var item = await queue.DeleteFromCollection(stoppingToken);

//                        bool result = await producerService.ProduceAsync(item.MessageSource, item);

//                        if (result)
//                        {
//                            Console.ForegroundColor = ConsoleColor.Green;
//                            Console.WriteLine("✅ Log Kafka'ya başarıyla gönderildi.");
//                        }
//                        else
//                        {
//                            Console.WriteLine("❌ Kafka'ya log gönderilemedi, bağlantı kontrol edilecek...");
//                            kafkaIsConnected = false; // Bağlantıyı tekrar test edeceğiz
//                            await queue.AddCollection(item); // Mesajı kuyruğa tekrar ekle
//                        }
//                    }
//                    catch (Exception ex)
//                    {
//                        Console.WriteLine($"⚠️ Beklenmeyen hata oluştu: {ex.Message}");
//                    }
//                }
//                // await Task.Delay(1000, stoppingToken); // 1 saniye bekle ve tekrar dene
//            }
//        }

//        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
//        {
//            int retryDelay = 2000;  // 5 saniye bekleme süresi
//            int retryAttempts = 0;
//            int maxRetryCount = 20; // Maksimum 20 kez deneyelim

//            while (!kafkaIsConnected && retryAttempts < maxRetryCount && !stoppingToken.IsCancellationRequested)
//            {
//                kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
//                if (!kafkaIsConnected)
//                {
//                    Console.WriteLine($"🔄 Kafka bağlantısı başarısız, {retryDelay / 1000} saniye sonra tekrar denenecek... ({retryAttempts + 1}/{maxRetryCount})");
//                    retryAttempts++;
//                    await Task.Delay(retryDelay, stoppingToken);
//                }
//            }

//            if (kafkaIsConnected)
//            {
//                Console.WriteLine("✅ Kafka bağlantısı tekrar sağlandı!");
//            }
//            else
//            {
//                Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, kuyruğa log eklenmeye devam edilecek.");
//            }
//        }
//    }
//}


using Business.abstracts;
using DataAccess.Dto.BaseLog;
using System.Collections.Concurrent;

namespace WebAPI.APIBackgroundService
{
    public class BlockingCollectionBackgroundService : BackgroundService
    {
        private readonly IBlockingCollection<BaseLogDTO> queue;
        private readonly IProducerService producerService;
        private readonly IKafkaMetadataService kafkaMetadataService;
        private bool kafkaIsConnected = false;

        public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue, IProducerService producerService, IKafkaMetadataService kafkaMetadataService)
        {
            this.queue = queue;
            this.producerService = producerService;
            this.kafkaMetadataService = kafkaMetadataService;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await CheckKafkaConnection(stoppingToken); // İlk bağlantıyı kontrol et

            // Paralel olarak çalışacak görevlerin listesi
            var tasks = new List<Task>();

            while (!stoppingToken.IsCancellationRequested)
            {
                if (!kafkaIsConnected)
                {
                    Console.WriteLine("⚠️ Kafka bağlantısı kaybedildi. Tekrar bağlanmayı deniyorum...\n");
                    await CheckKafkaConnection(stoppingToken); // Koparsa tekrar bağlan

                    if (!kafkaIsConnected)
                    {
                        Console.WriteLine("Tekrar Bağlanmayı 1 dakika sonra deneyecek\n");
                        await Task.Delay(60000);
                    }
                }

                if (kafkaIsConnected)
                {
                    try
                    {
                        // Paralel olarak kuyruğa işlem eklemek için birden fazla thread başlatıyoruz
                        tasks.Add(Task.Run(async () =>
                        {
                            var item = await queue.DeleteFromCollection(stoppingToken);

                            bool result = await producerService.ProduceAsync(item.MessageSource, item);

                            if (result)
                            {
                                Console.ForegroundColor = ConsoleColor.Green;
                                Console.WriteLine("✅ Log Kafka'ya başarıyla gönderildi.");
                            }
                            else
                            {
                                Console.WriteLine("❌ Kafka'ya log gönderilemedi, bağlantı kontrol edilecek...\n");
                                kafkaIsConnected = false; // Bağlantıyı tekrar test edeceğiz
                                await queue.AddCollection(item); // Mesajı kuyruğa tekrar ekle
                            }
                        }));
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"⚠️ Beklenmeyen hata oluştu: {ex.Message}");
                    }
                }

                // Burada, görevlerin tamamlanmasını bekliyoruz
                if (tasks.Count > 0)
                {
                    await Task.WhenAll(tasks); // Tüm paralel görevlerin tamamlanmasını bekle
                    tasks.Clear(); // Görev listesini temizle
                }

                // 1 saniye bekle ve tekrar dene
                //await Task.Delay(1000, stoppingToken);
            }
        }

        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
        {
            int retryDelay = 2000;  // 2 saniye bekleme süresi
            int retryAttempts = 0;
            int maxRetryCount = 20; // Maksimum 20 kez deneyelim

            while (!kafkaIsConnected && retryAttempts < maxRetryCount && !stoppingToken.IsCancellationRequested)
            {
                kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
                if (!kafkaIsConnected)
                {
                    Console.WriteLine($"🔄 Kafka bağlantısı başarısız, {retryDelay / 1000} saniye sonra tekrar denenecek... ({retryAttempts + 1}/{maxRetryCount})");
                    retryAttempts++;
                    await Task.Delay(retryDelay, stoppingToken);
                }
            }

            if (kafkaIsConnected)
            {
                Console.WriteLine("✅ Kafka bağlantısı tekrar sağlandı!");
            }
            else
            {
                Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, kuyruğa log eklenmeye devam edilecek.");
            }
        }
    }
}