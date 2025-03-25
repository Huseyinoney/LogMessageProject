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
    //public class BlockingCollectionBackgroundService : BackgroundService
    //{
    //    private readonly IBlockingCollection<BaseLogDTO> queue;
    //    private readonly IProducerService producerService;
    //    private readonly IKafkaMetadataService kafkaMetadataService;
    //    private bool kafkaIsConnected = false;

    //    public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue, IProducerService producerService, IKafkaMetadataService kafkaMetadataService)
    //    {
    //        this.queue = queue;
    //        this.producerService = producerService;
    //        this.kafkaMetadataService = kafkaMetadataService;
    //    }

    //    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    //    {
    //        await CheckKafkaConnection(stoppingToken); // İlk bağlantıyı kontrol et

    //        // Paralel olarak çalışacak görevlerin listesi
    //        var tasks = new List<Task>();

    //        while (!stoppingToken.IsCancellationRequested)
    //        {
    //            if (!kafkaIsConnected)
    //            {
    //                Console.WriteLine("⚠️ Kafka bağlantısı kaybedildi. Tekrar bağlanmayı deniyorum...\n");
    //                await CheckKafkaConnection(stoppingToken); // Koparsa tekrar bağlan

    //                if (!kafkaIsConnected)
    //                {
    //                    Console.WriteLine("Tekrar Bağlanmayı 1 dakika sonra deneyecek\n");
    //                    await Task.Delay(60000);
    //                }
    //            }

    //            if (kafkaIsConnected)
    //            {
    //                try
    //                {
    //                    // Paralel olarak kuyruğa işlem eklemek için birden fazla thread başlatıyoruz
    //                    tasks.Add(Task.Run(async () =>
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
    //                            Console.WriteLine("❌ Kafka'ya log gönderilemedi, bağlantı kontrol edilecek...\n");
    //                            kafkaIsConnected = false; // Bağlantıyı tekrar test edeceğiz
    //                            await queue.AddCollection(item); // Mesajı kuyruğa tekrar ekle
    //                        }
    //                    }));
    //                }
    //                catch (Exception ex)
    //                {
    //                    Console.WriteLine($"⚠️ Beklenmeyen hata oluştu: {ex.Message}");
    //                }
    //            }

    //            // Burada, görevlerin tamamlanmasını bekliyoruz
    //            if (tasks.Count > 0)
    //            {
    //                await Task.WhenAll(tasks); // Tüm paralel görevlerin tamamlanmasını bekle
    //                tasks.Clear(); // Görev listesini temizle
    //            }

    //            // 1 saniye bekle ve tekrar dene
    //            //await Task.Delay(1000, stoppingToken);
    //        }
    //    }

    //    private async Task CheckKafkaConnection(CancellationToken stoppingToken)
    //    {
    //        int retryDelay = 2000;  // 2 saniye bekleme süresi
    //        int retryAttempts = 0;
    //        int maxRetryCount = 20; // Maksimum 20 kez deneyelim

    //        while (!kafkaIsConnected && retryAttempts < maxRetryCount && !stoppingToken.IsCancellationRequested)
    //        {
    //            kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
    //            if (!kafkaIsConnected)
    //            {
    //                Console.WriteLine($"🔄 Kafka bağlantısı başarısız, {retryDelay / 1000} saniye sonra tekrar denenecek... ({retryAttempts + 1}/{maxRetryCount})");
    //                retryAttempts++;
    //                await Task.Delay(retryDelay, stoppingToken);
    //            }
    //        }

    //        if (kafkaIsConnected)
    //        {
    //            Console.WriteLine("✅ Kafka bağlantısı tekrar sağlandı!");
    //        }
    //        else
    //        {
    //            Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, kuyruğa log eklenmeye devam edilecek.");
    //        }
    //    }
    //}


    //GÜNCEL
    //public class BlockingCollectionBackgroundService : BackgroundService
    //{
    //    private readonly IBlockingCollection<BaseLogDTO> queue;
    //    private readonly IProducerService producerService;
    //    private readonly IKafkaMetadataService kafkaMetadataService;
    //    private bool kafkaIsConnected = false;
    //    private const int BatchSize = 1000; // Toplu gönderim için belirlenen batch boyutu
    //    private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new ConcurrentDictionary<string, List<BaseLogDTO>>();

    //    public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue, IProducerService producerService, IKafkaMetadataService kafkaMetadataService)
    //    {
    //        this.queue = queue;
    //        this.producerService = producerService;
    //        this.kafkaMetadataService = kafkaMetadataService;
    //    }

    //    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    //    {
    //        await CheckKafkaConnection(stoppingToken); // İlk bağlantıyı kontrol et

    //        while (!stoppingToken.IsCancellationRequested)
    //        {
    //            if (!kafkaIsConnected)
    //            {
    //                Console.WriteLine("⚠️ Kafka bağlantısı kaybedildi. Tekrar bağlanmayı deniyorum...\n");
    //                await CheckKafkaConnection(stoppingToken); // Koparsa tekrar bağlan

    //                if (!kafkaIsConnected)
    //                {
    //                    Console.WriteLine("Tekrar Bağlanmayı 1 dakika sonra deneyecek\n");
    //                    await Task.Delay(60000);
    //                }
    //            }

    //            if (kafkaIsConnected)
    //            {
    //                try
    //                {
    //                    // Logları topic'e göre grupla
    //                    while (!stoppingToken.IsCancellationRequested)
    //                    {
    //                        var item = await queue.DeleteFromCollection(stoppingToken);

    //                        // Logun topic bilgisine göre grupla
    //                        if (!topicBatches.ContainsKey(item.MessageSource))
    //                        {
    //                            topicBatches[item.MessageSource] = new List<BaseLogDTO>();
    //                        }

    //                        topicBatches[item.MessageSource].Add(item);

    //                        // Eğer o topic için batch boyutuna ulaşıldıysa, gönderebilirizl
    //                        if (topicBatches[item.MessageSource].Count >= BatchSize)
    //                        {
    //                            await SendBatchToKafka(item.MessageSource, topicBatches[item.MessageSource]);
    //                            topicBatches[item.MessageSource].Clear(); // Batch'i gönderdikten sonra temizle
    //                        }
    //                    }
    //                }
    //                catch (Exception ex)
    //                {
    //                    Console.WriteLine($"⚠️ Beklenmeyen hata oluştu: {ex.Message}");
    //                }
    //            }

    //            // 1 saniye bekle ve tekrar dene
    //            await Task.Delay(1000, stoppingToken);
    //        }
    //    }

    //    private async Task SendBatchToKafka(string topic, List<BaseLogDTO> batch)
    //    {
    //        try
    //        {
    //            bool result = await producerService.ProduceBatchAsync(topic, batch);

    //            if (result)
    //            {
    //                Console.ForegroundColor = ConsoleColor.Green;
    //                Console.WriteLine($"✅ {topic} topic'ine toplu log başarıyla gönderildi.");
    //            }
    //            else
    //            {
    //                Console.WriteLine($"❌ {topic} topic'ine toplu log gönderilemedi, bağlantı kontrol edilecek...\n");
    //                kafkaIsConnected = false; // Bağlantıyı tekrar test edeceğiz
    //                foreach (var item in batch)
    //                {
    //                    await queue.AddCollection(item); // Mesajları kuyruğa tekrar ekle
    //                }
    //            }
    //        }
    //        catch (Exception ex)
    //        {
    //            Console.WriteLine($"⚠️ {topic} topic'ine gönderim hatası: {ex.Message}");
    //        }
    //    }

    //    private async Task CheckKafkaConnection(CancellationToken stoppingToken)
    //    {
    //        int retryDelay = 2000;  // 2 saniye bekleme süresi
    //        int retryAttempts = 0;
    //        int maxRetryCount = 20; // Maksimum 20 kez deneyelim

    //        while (!kafkaIsConnected && retryAttempts < maxRetryCount && !stoppingToken.IsCancellationRequested)
    //        {
    //            kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
    //            if (!kafkaIsConnected)
    //            {
    //                Console.WriteLine($"🔄 Kafka bağlantısı başarısız, {retryDelay / 1000} saniye sonra tekrar denenecek... ({retryAttempts + 1}/{maxRetryCount})");
    //                retryAttempts++;
    //                await Task.Delay(retryDelay, stoppingToken);
    //            }
    //        }

    //        if (kafkaIsConnected)
    //        {
    //            Console.WriteLine("✅ Kafka bağlantısı tekrar sağlandı!");
    //        }
    //        else
    //        {
    //            Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, kuyruğa log eklenmeye devam edilecek.");
    //        }
    //    }
    //}


    //TEST için kullanıyorum bu kodu
    public class BlockingCollectionBackgroundService : BackgroundService
    {
        private readonly IBlockingCollection<BaseLogDTO> queue;
        private readonly IProducerService producerService;
        private readonly IKafkaMetadataService kafkaMetadataService;
        private bool kafkaIsConnected = false;
        private const int BatchSize = 1000;
        private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
        private readonly ConcurrentDictionary<string, DateTime> lastReceivedTime = new();
        private readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(10);
        private readonly TimeSpan BatchSendInterval = TimeSpan.FromSeconds(30);

        public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue,
            IProducerService producerService,
            IKafkaMetadataService kafkaMetadataService)
        {
            this.queue = queue;
            this.producerService = producerService;
            this.kafkaMetadataService = kafkaMetadataService;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await CheckKafkaConnection(stoppingToken);
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!kafkaIsConnected)
                {
                    await CheckKafkaConnection(stoppingToken);
                    // await Task.Delay(5000, stoppingToken); // Bağlantı sağlanana kadar bekle
                    continue;
                }

                var queueProcessingTask = ProcessQueueAsync(stoppingToken);
                var batchSenderTask = PeriodicBatchSender(stoppingToken);

                await Task.WhenAny(queueProcessingTask, batchSenderTask);
            }
        }

        private async Task ProcessQueueAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested && kafkaIsConnected)
            {
                try
                {
                    var item = await queue.DeleteFromCollection(stoppingToken);
                    Console.WriteLine(item.MessageSource);
                    if (item is not null)
                    {
                        if (!topicBatches.ContainsKey(item.MessageSource))
                        {
                            topicBatches[item.MessageSource] = new List<BaseLogDTO>();
                        }
                        topicBatches[item.MessageSource].Add(item);
                        lastReceivedTime[item.MessageSource] = DateTime.UtcNow;

                        if (topicBatches[item.MessageSource].Count >= BatchSize)
                        {
                            await SendBatchToKafka(item.MessageSource, topicBatches[item.MessageSource]);
                            topicBatches[item.MessageSource].Clear();
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"⚠️ Kuyruk okuma hatası: {ex.Message}");
                }
            }
        }

        private async Task PeriodicBatchSender(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested && kafkaIsConnected)
            {
                try
                {
                    await Task.Delay(BatchSendInterval, stoppingToken);

                    var expiredTopics = lastReceivedTime
                        .Where(x => DateTime.UtcNow - x.Value >= MaxWaitTime)
                        .Select(x => x.Key)
                        .ToList();

                    foreach (var topic in expiredTopics)
                    {
                        if (topicBatches.TryGetValue(topic, out var batch) && batch.Count > 0)
                        {
                            await SendBatchToKafka(topic, batch);
                            batch.Clear();
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"⚠️ Batch gönderim hatası: {ex.Message}");
                }
            }
        }

        private async Task SendBatchToKafka(string topic, List<BaseLogDTO> batch)
        {
            try
            {
                bool result = await producerService.ProduceBatchAsync(topic, batch);
                if (result)
                {
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"✅ {topic} topic'ine toplu log başarıyla gönderildi.");
                }
                else
                {
                    Console.WriteLine($"❌ {topic} topic'ine toplu log gönderilemedi, bağlantı kontrol edilecek...");
                    kafkaIsConnected = false;
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"⚠️ {topic} topic'ine gönderim hatası: {ex.Message}");
            }
        }

        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
        {
            int retryDelay = 2000;
            int retryAttempts = 0;
            int maxRetryCount = 20;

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
                Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, yeniden bağlanma denemesi yapılacak.");
            }
        }
    }
}