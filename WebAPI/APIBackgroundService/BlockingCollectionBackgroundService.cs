//using Business.abstracts;
//using DataAccess.Dto.BaseLog;
//using System.Collections.Concurrent;

//namespace WebAPI.APIBackgroundService
//{
//    //TEST için kullanıyorum bu kodu
//    public class BlockingCollectionBackgroundService : BackgroundService
//    {
//        private readonly IBlockingCollection<BaseLogDTO> queue;
//        private readonly IProducerService producerService;
//        private readonly IKafkaMetadataService kafkaMetadataService;
//        private bool kafkaIsConnected = false;
//        private const int BatchSize = 1000;
//        private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
//        private readonly ConcurrentDictionary<string, DateTime> lastReceivedTime = new();
//        private readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(10);
//        private readonly TimeSpan BatchSendInterval = TimeSpan.FromSeconds(30);

//        public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue,
//            IProducerService producerService,
//            IKafkaMetadataService kafkaMetadataService)
//        {
//            this.queue = queue;
//            this.producerService = producerService;
//            this.kafkaMetadataService = kafkaMetadataService;
//        }

//        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
//        {
//            await CheckKafkaConnection(stoppingToken);
//            while (!stoppingToken.IsCancellationRequested)
//            {
//                if (!kafkaIsConnected)
//                {
//                    await CheckKafkaConnection(stoppingToken);
//                    // await Task.Delay(5000, stoppingToken); // Bağlantı sağlanana kadar bekle
//                    continue;
//                }

//                var queueProcessingTask = ProcessQueueAsync(stoppingToken);
//                var batchSenderTask = PeriodicBatchSender(stoppingToken);

//                await Task.WhenAny(queueProcessingTask, batchSenderTask);
//            }
//        }

//        private async Task ProcessQueueAsync(CancellationToken stoppingToken)
//        {
//            while (!stoppingToken.IsCancellationRequested && kafkaIsConnected)
//            {
//                try
//                {
//                    var item = await queue.DeleteFromCollection(stoppingToken);
//                    Console.WriteLine(item.MessageSource);
//                    if (item is not null)
//                    {
//                        if (!topicBatches.ContainsKey(item.MessageSource))
//                        {
//                            topicBatches[item.MessageSource] = new List<BaseLogDTO>();
//                        }

//                        topicBatches[item.MessageSource].Add(item);
//                        lastReceivedTime[item.MessageSource] = DateTime.UtcNow;

//                        if (topicBatches[item.MessageSource].Count >= BatchSize)
//                        {
//                            await SendBatchToKafka(item.MessageSource, topicBatches[item.MessageSource]);
//                            topicBatches[item.MessageSource].Clear();
//                        }
//                    }
//                }
//                catch (OperationCanceledException)
//                {
//                    break;
//                }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($"⚠️ Kuyruk okuma hatası: {ex.Message}");
//                }
//            }
//        }

//        private async Task PeriodicBatchSender(CancellationToken stoppingToken)
//        {
//            while (!stoppingToken.IsCancellationRequested && kafkaIsConnected)
//            {
//                try
//                {
//                    await Task.Delay(BatchSendInterval, stoppingToken);

//                    var expiredTopics = lastReceivedTime
//                        .Where(x => DateTime.UtcNow - x.Value >= MaxWaitTime)
//                        .Select(x => x.Key)
//                        .ToList();

//                    foreach (var topic in expiredTopics)
//                    {
//                        if (topicBatches.TryGetValue(topic, out var batch) && batch.Count > 0)
//                        {
//                            await SendBatchToKafka(topic, batch);
//                            batch.Clear();
//                        }
//                    }
//                }
//                catch (OperationCanceledException)
//                {
//                    break;
//                }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($"⚠️ Batch gönderim hatası: {ex.Message}");
//                }
//            }
//        }

//        private async Task SendBatchToKafka(string topic, List<BaseLogDTO> batch)
//        {
//            try
//            {
//                bool result = await producerService.ProduceBatchAsync(topic, batch);
//                if (result)
//                {
//                    Console.ForegroundColor = ConsoleColor.Green;
//                    Console.WriteLine($"✅ {topic} topic'ine toplu log başarıyla gönderildi.");
//                }
//                else
//                {
//                    Console.ForegroundColor = ConsoleColor.Red;
//                    Console.WriteLine($"❌ {topic} topic'ine toplu log gönderilemedi, bağlantı kontrol edilecek...");
//                    kafkaIsConnected = false;
//                    foreach (var item in batch)
//                    {
//                        await queue.AddCollection(item); // Mesajları kuyruğa tekrar ekle
//                    }
//                    //gönderilmeyen loglar uçuyor tut
//                }
//            }
//            catch (Exception ex)
//            {
//                Console.WriteLine($"⚠️ {topic} topic'ine gönderim hatası: {ex.Message}");
//            }
//        }

//        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
//        {
//            int retryDelay = 2000;
//            int retryAttempts = 0;
//            int maxRetryCount = 20;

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
//                Console.WriteLine("🚨 Kafka bağlantısı uzun süredir sağlanamıyor, yeniden bağlanma denemesi yapılacak.");
//            }
//        }
//    }
//}
//TEST EDİLECEK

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

        private const int BatchSize = 1000;
        private readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(15);
        private readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(30);

        private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
        private readonly ConcurrentDictionary<string, DateTime> firstReceivedTimes = new();


        //Buradaki kodlar test için eklenecek concurency için

        private readonly ConcurrentDictionary<string, SemaphoreSlim> topicLocks = new();

        private SemaphoreSlim GetTopicLock(string topic)
        {
            return topicLocks.GetOrAdd(topic, _ => new SemaphoreSlim(1, 1));
        }


        //

        public BlockingCollectionBackgroundService(
            IBlockingCollection<BaseLogDTO> queue,
            IProducerService producerService,
            IKafkaMetadataService kafkaMetadataService)
        {
            this.queue = queue;
            this.producerService = producerService;
            this.kafkaMetadataService = kafkaMetadataService;
        }

        //protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        //{
        //    await CheckKafkaConnection(stoppingToken);

        //    var processingTask = ProcessQueueAsync(stoppingToken);
        //    var periodicTask = PeriodicBatchSenderAsync(stoppingToken);

        //    await Task.WhenAll(processingTask, periodicTask);
        //}

        //private async Task ProcessQueueAsync(CancellationToken stoppingToken)
        //{
        //    while (!stoppingToken.IsCancellationRequested)
        //    {
        //        if (!kafkaIsConnected)
        //        {
        //            await CheckKafkaConnection(stoppingToken);
        //            await Task.Delay(1000, stoppingToken);
        //            continue;
        //        }

        //        try
        //        {
        //            var item = await queue.DeleteFromCollection(stoppingToken);

        //            if (item is null)
        //                continue;

        //            var topic = item.MessageSource;

        //            var batch = topicBatches.GetOrAdd(topic, _ => new List<BaseLogDTO>());
        //            batch.Add(item);

        //            if (!firstReceivedTimes.ContainsKey(topic))
        //            {
        //                firstReceivedTimes[topic] = DateTime.UtcNow;
        //            }

        //            if (batch.Count >= BatchSize)
        //            {
        //                await SendBatchToKafka(topic, batch);
        //                batch.Clear();
        //                firstReceivedTimes.TryRemove(topic, out _);
        //            }
        //        }
        //        catch (OperationCanceledException) { break; }
        //        catch (Exception ex)
        //        {
        //            Console.WriteLine($"⚠️ Kuyruk okuma hatası: {ex.Message}");
        //        }
        //    }
        //}


        //// bu metodda bi mantık hatası var ama publishte çalışıyordu
        //private async Task PeriodicBatchSenderAsync(CancellationToken stoppingToken)
        //{
        //    try
        //    {
        //        while (!stoppingToken.IsCancellationRequested)
        //        {
        //            await Task.Delay(CheckInterval, stoppingToken);

        //            if (!kafkaIsConnected)
        //                continue;

        //            foreach (var topic in topicBatches.Keys)
        //            {
        //                if (firstReceivedTimes.TryGetValue(topic, out var firstTime) &&
        //                    topicBatches.TryGetValue(topic, out var batch) &&
        //                    batch.Count > 0)
        //                {
        //                    if ((DateTime.UtcNow - firstTime) >= MaxWaitTime)
        //                    {
        //                        await SendBatchToKafka(topic, batch);
        //                        batch.Clear();
        //                        firstReceivedTimes.TryRemove(topic, out _);
        //                    }
        //                }
        //            }
        //        }
        //    }
        //    catch (Exception ex)
        //    {

        //        Console.WriteLine(ex.Message.ToString());
        //    }
        //}

        //private async Task SendBatchToKafka(string topic, List<BaseLogDTO> batch)
        //{
        //    try
        //    {
        //        var failedLogs = await producerService.ProduceBatchAsync(topic, batch);
        //        int successCount = batch.Count - failedLogs.Count;

        //        if (failedLogs.Count == 0)
        //        {
        //            Console.ForegroundColor = ConsoleColor.Green;
        //            Console.WriteLine($"✅ {topic} topic'ine {batch.Count} log başarıyla gönderildi.");
        //        }
        //        else
        //        {
        //            Console.ForegroundColor = ConsoleColor.Yellow;
        //            Console.WriteLine($"⚠️ {successCount} log gönderildi, {failedLogs.Count} log başarısız. Kuyruğa alınıyor...");
        //            kafkaIsConnected = false;

        //            foreach (var log in failedLogs)
        //            {
        //                await queue.AddCollection(log);
        //            }
        //        }
        //    }
        //    catch (Exception ex)
        //    {
        //        Console.ForegroundColor = ConsoleColor.Red;
        //        Console.WriteLine($"⚠️ Kafka gönderim hatası: {ex.Message}");
        //    }
        //    finally
        //    {
        //        Console.ResetColor();
        //    }
        //}

        private async Task<bool> SendBatchToKafka(string topic, List<BaseLogDTO> batch)
        {
            try
            {
                var failedLogs = await producerService.ProduceBatchAsync(topic, batch);
                int successCount = batch.Count - failedLogs.Count;

                if (failedLogs.Count == 0)
                {
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($" {topic} topic'ine {batch.Count} log başarıyla gönderildi.");
                    return true;
                }
                else
                {
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine($" {successCount} log gönderildi, {failedLogs.Count} log başarısız. Kuyruğa alınıyor...");
                    kafkaIsConnected = false;

                    foreach (var log in failedLogs)
                    {
                        await queue.AddCollection(log);
                    }

                    return false;
                }
            }
            catch (Exception ex)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($" Kafka gönderim hatası: {ex.Message}");
                kafkaIsConnected = false;
                return false;
            }
            finally
            {
                Console.ResetColor();
            }
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await CheckKafkaConnection(stoppingToken);

            while (!stoppingToken.IsCancellationRequested)
            {
                var processingTask = ProcessQueueAsync(stoppingToken);
                var batchSenderTask = PeriodicBatchSenderAsync(stoppingToken);

                var completedTask = await Task.WhenAny(processingTask, batchSenderTask);

                if (completedTask.IsFaulted)
                {
                    Console.WriteLine(" Bir görev hata verdi, yeniden başlatılıyor...");
                    // Hatalıysa Kafka bağlantısını yeniden kontrol et
                    await CheckKafkaConnection(stoppingToken);
                }
                else if (completedTask.IsCanceled)
                {
                    break;
                }
                // Eğer tamamlandıysa (olması zor), döngü devam eder ve görevler tekrar başlar
            }
        }

        private async Task ProcessQueueAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                //test için
                SemaphoreSlim topicLock = null;
                //
                try
                {
                    if (!kafkaIsConnected)
                    {
                        //await CheckKafkaConnection(stoppingToken);
                        await Task.Delay(1000, stoppingToken);
                        continue;
                    }


                    var item = await queue.DeleteFromCollection(stoppingToken);
                    if (item is null)
                        continue;

                    var topic = item.MessageSource;

                    // test için 

                    topicLock = GetTopicLock(topic);
                    await topicLock.WaitAsync(stoppingToken);

                    //
                    var batch = topicBatches.GetOrAdd(topic, _ => new List<BaseLogDTO>());
                    batch.Add(item);

                    if (!firstReceivedTimes.ContainsKey(topic))
                        firstReceivedTimes[topic] = DateTime.UtcNow;

                    //if (batch.Count >= BatchSize)
                    //{
                    //    await SendBatchToKafka(topic, batch);
                    //    batch.Clear();
                    //    firstReceivedTimes.TryRemove(topic, out _);
                    //}

                    if (batch.Count >= BatchSize)
                    {
                        var success = await SendBatchToKafka(topic, batch);
                        if (success)
                        {
                            batch.Clear();
                            firstReceivedTimes.TryRemove(topic, out _);
                        }
                        else
                        {
                            batch.Clear();
                            await Task.Delay(1000, stoppingToken); // opsiyonel: tekrar denemeden önce bekle
                        }
                    }
                }


                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($" ProcessQueueAsync hatası: {ex.Message}");
                }
                finally
                {
                    topicLock?.Release(); // lock'u her durumda serbest bırak
                }

            }
        }

        //private async Task PeriodicBatchSenderAsync(CancellationToken stoppingToken)
        //{
        //    while (!stoppingToken.IsCancellationRequested)
        //    {


        //        try
        //        {
        //            await Task.Delay(CheckInterval, stoppingToken);

        //            if (!kafkaIsConnected)
        //            {

        //                await CheckKafkaConnection(stoppingToken);
        //                await Task.Delay(1000, stoppingToken);
        //                continue;
        //            }

        //            foreach (var topic in topicBatches.Keys.ToList())
        //            {
        //                //
        //                SemaphoreSlim topicLock = null;
        //                //
        //                if (firstReceivedTimes.TryGetValue(topic, out var firstTime) &&
        //                    topicBatches.TryGetValue(topic, out var batch) &&
        //                    batch.Count > 0)
        //                {
        //                    //if ((DateTime.UtcNow - firstTime) >= MaxWaitTime)
        //                    //{
        //                    //    await SendBatchToKafka(topic, batch);
        //                    //    batch.Clear();
        //                    //    firstReceivedTimes.TryRemove(topic, out _);
        //                    //}

        //                    //
        //                    topicLock = GetTopicLock(topic);
        //                    await topicLock.WaitAsync(stoppingToken);
        //                    //

        //                    if ((DateTime.UtcNow - firstTime) >= MaxWaitTime)
        //                    {
        //                        var success = await SendBatchToKafka(topic, batch);
        //                        if (success)
        //                        {
        //                            batch.Clear();
        //                            firstReceivedTimes.TryRemove(topic, out _);
        //                        }
        //                        else
        //                        {
        //                            batch.Clear();
        //                            await Task.Delay(1000, stoppingToken); // opsiyonel: Kafka yoksa biraz bekle
        //                        }
        //                    }
        //                }
        //            }
        //        }
        //        catch (OperationCanceledException)
        //        {
        //            break;
        //        }
        //        catch (Exception ex)
        //        {
        //            Console.WriteLine($"⚠️ PeriodicBatchSenderAsync hatası: {ex.Message}");
        //        }

        //    }
        //}


        private async Task PeriodicBatchSenderAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(CheckInterval, stoppingToken);

                    if (!kafkaIsConnected)
                    {
                        await CheckKafkaConnection(stoppingToken);
                        await Task.Delay(1000, stoppingToken);
                        continue;
                    }

                    foreach (var topic in topicBatches.Keys.ToList())
                    {
                        SemaphoreSlim topicLock = null;

                        try
                        {
                            if (firstReceivedTimes.TryGetValue(topic, out var firstTime) &&
                                topicBatches.TryGetValue(topic, out var batch) &&
                                batch.Count > 0)
                            {
                                if ((DateTime.UtcNow - firstTime) >= MaxWaitTime)
                                {
                                    topicLock = GetTopicLock(topic);
                                    await topicLock.WaitAsync(stoppingToken);

                                    var success = await SendBatchToKafka(topic, batch);
                                    if (success)
                                    {
                                        batch.Clear();
                                        firstReceivedTimes.TryRemove(topic, out _);
                                    }
                                    else
                                    {
                                        batch.Clear();
                                        await Task.Delay(1000, stoppingToken);
                                    }
                                }
                            }
                        }
                        catch (Exception ex)
                        {
                            Console.WriteLine($" PeriodicBatchSenderAsync iç topic hatası: {ex.Message}");
                        }
                        finally
                        {
                            topicLock?.Release();
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($" PeriodicBatchSenderAsync hatası: {ex.Message}");
                }
            }
        }

        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
        {
            int retryCount = 0;
            const int maxRetry = 10;

            while (!kafkaIsConnected && retryCount < maxRetry && !stoppingToken.IsCancellationRequested)
            {
                kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
                if (!kafkaIsConnected)
                {
                    Console.WriteLine($" Kafka bağlantısı kurulamadı. {retryCount + 1}/{maxRetry} tekrar denenecek...");
                    retryCount++;
                    await Task.Delay(2000, stoppingToken);
                }
            }

            Console.WriteLine(kafkaIsConnected
                ? " Kafka bağlantısı sağlandı!"
                : " Kafka bağlantısı kurulamadı.");
        }
    }
}