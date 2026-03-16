//using Business.abstracts;
//using DataAccess.Dto.BaseLog;
//using System.Collections.Concurrent;

//namespace WebAPI.APIBackgroundService
//{
//    public class BlockingCollectionBackgroundService : BackgroundService
//    {
//        private readonly IBlockingCollection<BaseLogDTO> queue;
//        private readonly IProducerService producerService;
//        private readonly IKafkaMetadataService kafkaMetadataService;

//        private bool kafkaIsConnected = false;

//        private const int BatchSize = 1000;
//        private readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(15);
//        private readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(30);

//        private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
//        private readonly ConcurrentDictionary<string, DateTime> firstReceivedTimes = new();


//        //Buradaki kodlar test için eklenecek concurency için

//        private readonly ConcurrentDictionary<string, SemaphoreSlim> topicLocks = new();

//        private SemaphoreSlim GetTopicLock(string topic)
//        {
//            return topicLocks.GetOrAdd(topic, _ => new SemaphoreSlim(1, 1));
//        }


//        //

//        public BlockingCollectionBackgroundService(
//            IBlockingCollection<BaseLogDTO> queue,
//            IProducerService producerService,
//            IKafkaMetadataService kafkaMetadataService)
//        {
//            this.queue = queue;
//            this.producerService = producerService;
//            this.kafkaMetadataService = kafkaMetadataService;
//        }



//        private async Task<bool> SendBatchToKafka(string topic, List<BaseLogDTO> batch)
//        {
//            try
//            {
//                var failedLogs = await producerService.ProduceBatchAsync(topic, batch);
//                int successCount = batch.Count - failedLogs.Count;

//                if (failedLogs.Count == 0)
//                {
//                    Console.ForegroundColor = ConsoleColor.Green;
//                    Console.WriteLine($" {topic} topic'ine {batch.Count} log başarıyla gönderildi.");
//                    return true;
//                }
//                else
//                {
//                    Console.ForegroundColor = ConsoleColor.Yellow;
//                    Console.WriteLine($" {successCount} log gönderildi, {failedLogs.Count} log başarısız. Kuyruğa alınıyor...");
//                    kafkaIsConnected = false;

//                    foreach (var log in failedLogs)
//                    {
//                        await queue.AddCollection(log);
//                    }

//                    return false;
//                }
//            }
//            catch (Exception ex)
//            {
//                Console.ForegroundColor = ConsoleColor.Red;
//                Console.WriteLine($" Kafka gönderim hatası: {ex.Message}");
//                kafkaIsConnected = false;
//                return false;
//            }
//            finally
//            {
//                Console.ResetColor();
//            }
//        }

//        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
//        {
//            await CheckKafkaConnection(stoppingToken);

//            while (!stoppingToken.IsCancellationRequested)
//            {
//                var processingTask = ProcessQueueAsync(stoppingToken);
//                var batchSenderTask = PeriodicBatchSenderAsync(stoppingToken);

//                var completedTask = await Task.WhenAny(processingTask, batchSenderTask);

//                if (completedTask.IsFaulted)
//                {
//                    Console.WriteLine(" Bir görev hata verdi, yeniden başlatılıyor...");
//                    // Hatalıysa Kafka bağlantısını yeniden kontrol et
//                    await CheckKafkaConnection(stoppingToken);
//                }
//                else if (completedTask.IsCanceled)
//                {
//                    break;
//                }
//                // Eğer tamamlandıysa (olması zor), döngü devam eder ve görevler tekrar başlar
//            }
//        }

//        private async Task ProcessQueueAsync(CancellationToken stoppingToken)
//        {
//            while (!stoppingToken.IsCancellationRequested)
//            {
//                //test için
//                SemaphoreSlim topicLock = null;
//                //
//                try
//                {
//                    if (!kafkaIsConnected)
//                    {
//                        //await CheckKafkaConnection(stoppingToken);
//                        await Task.Delay(1000, stoppingToken);
//                        continue;
//                    }


//                    var item = await queue.DeleteFromCollection(stoppingToken);
//                    if (item is null)
//                        continue;

//                    var topic = item.MessageSource;

//                    // test için 

//                    topicLock = GetTopicLock(topic);
//                    await topicLock.WaitAsync(stoppingToken);

//                    //
//                    var batch = topicBatches.GetOrAdd(topic, _ => new List<BaseLogDTO>());
//                    batch.Add(item);

//                    if (!firstReceivedTimes.ContainsKey(topic))
//                        firstReceivedTimes[topic] = DateTime.UtcNow;

//                    //if (batch.Count >= BatchSize)
//                    //{
//                    //    await SendBatchToKafka(topic, batch);
//                    //    batch.Clear();
//                    //    firstReceivedTimes.TryRemove(topic, out _);
//                    //}

//                    if (batch.Count >= BatchSize)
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
//                            await Task.Delay(1000, stoppingToken); // opsiyonel: tekrar denemeden önce bekle
//                        }
//                    }
//                }


//                catch (OperationCanceledException)
//                {
//                    break;
//                }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($" ProcessQueueAsync hatası: {ex.Message}");
//                }
//                finally
//                {
//                    topicLock?.Release(); // lock'u her durumda serbest bırak
//                }

//            }
//        }

//        private async Task PeriodicBatchSenderAsync(CancellationToken stoppingToken)
//        {
//            while (!stoppingToken.IsCancellationRequested)
//            {
//                try
//                {
//                    await Task.Delay(CheckInterval, stoppingToken);

//                    if (!kafkaIsConnected)
//                    {
//                        await CheckKafkaConnection(stoppingToken);
//                        await Task.Delay(1000, stoppingToken);
//                        continue;
//                    }

//                    foreach (var topic in topicBatches.Keys.ToList())
//                    {
//                        SemaphoreSlim topicLock = null;

//                        try
//                        {
//                            if (firstReceivedTimes.TryGetValue(topic, out var firstTime) &&
//                                topicBatches.TryGetValue(topic, out var batch) &&
//                                batch.Count > 0)
//                            {
//                                if ((DateTime.UtcNow - firstTime) >= MaxWaitTime)
//                                {
//                                    topicLock = GetTopicLock(topic);
//                                    await topicLock.WaitAsync(stoppingToken);

//                                    var success = await SendBatchToKafka(topic, batch);
//                                    if (success)
//                                    {
//                                        batch.Clear();
//                                        firstReceivedTimes.TryRemove(topic, out _);
//                                    }
//                                    else
//                                    {
//                                        batch.Clear();
//                                        await Task.Delay(1000, stoppingToken);
//                                    }
//                                }
//                            }
//                        }
//                        catch (Exception ex)
//                        {
//                            Console.WriteLine($" PeriodicBatchSenderAsync iç topic hatası: {ex.Message}");
//                        }
//                        finally
//                        {
//                            topicLock?.Release();
//                        }
//                    }
//                }
//                catch (OperationCanceledException)
//                {
//                    break;
//                }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($" PeriodicBatchSenderAsync hatası: {ex.Message}");
//                }
//            }
//        }

//        private async Task CheckKafkaConnection(CancellationToken stoppingToken)
//        {
//            int retryCount = 0;
//            const int maxRetry = 10;

//            while (!kafkaIsConnected && retryCount < maxRetry && !stoppingToken.IsCancellationRequested)
//            {
//                kafkaIsConnected = kafkaMetadataService.IsKafkaAlive();
//                if (!kafkaIsConnected)
//                {
//                    Console.WriteLine($" Kafka bağlantısı kurulamadı. {retryCount + 1}/{maxRetry} tekrar denenecek...");
//                    retryCount++;
//                    await Task.Delay(2000, stoppingToken);
//                }
//            }

//            Console.WriteLine(kafkaIsConnected
//                ? " Kafka bağlantısı sağlandı!"
//                : " Kafka bağlantısı kurulamadı.");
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

        // 0 = disconnected, 1 = connected
        private int kafkaConnected = 0;

        private const int BatchSize = 1000;
        private static readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(15);
        private static readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(5);

        private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
        private readonly ConcurrentDictionary<string, DateTime> firstReceivedTimes = new();

        // flush guard (0 = idle, 1 = flushing)
        private readonly ConcurrentDictionary<string, int> flushingTopics = new();

        public BlockingCollectionBackgroundService(
            IBlockingCollection<BaseLogDTO> queue,
            IProducerService producerService,
            IKafkaMetadataService kafkaMetadataService)
        {
            this.queue = queue;
            this.producerService = producerService;
            this.kafkaMetadataService = kafkaMetadataService;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var consumer = Task.Run(() => ProcessQueueAsync(stoppingToken), stoppingToken);
            var timer = Task.Run(() => PeriodicFlushAsync(stoppingToken), stoppingToken);
            var kafkaHealth = Task.Run(() => KafkaHealthLoopAsync(stoppingToken), stoppingToken);

            await Task.WhenAll(consumer, timer, kafkaHealth);
        }

        // 🔹 QUEUE CONSUMER
        private async Task ProcessQueueAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    if (Volatile.Read(ref kafkaConnected) == 0)
                    {
                        await Task.Delay(500, token);
                        continue;
                    }

                    var item = await queue.DeleteFromCollection(token);
                    if (item == null) continue;

                    var topic = item.MessageSource;

                    var batch = topicBatches.GetOrAdd(topic, _ => new List<BaseLogDTO>());
                    batch.Add(item);

                    firstReceivedTimes.TryAdd(topic, DateTime.UtcNow);

                    if (batch.Count >= BatchSize)
                        _ = TryFlushAsync(topic, token);
                }
                catch (OperationCanceledException) { break; }
                catch (Exception ex)
                {
                    Console.WriteLine($"ProcessQueue error: {ex}");
                }
            }
        }

        // 🔹 TIMER FLUSH
        private async Task PeriodicFlushAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(CheckInterval, token);

                    if (Volatile.Read(ref kafkaConnected) == 0)
                        continue;

                    foreach (var kvp in firstReceivedTimes)
                    {
                        if (DateTime.UtcNow - kvp.Value >= MaxWaitTime)
                            _ = TryFlushAsync(kvp.Key, token);
                    }
                }
                catch (OperationCanceledException) { break; }
                catch (Exception ex)
                {
                    Console.WriteLine($"PeriodicFlush error: {ex}");
                }
            }
        }

        // 🔹 ATOMIC FLUSH (LOCK YOK)
        private async Task TryFlushAsync(string topic, CancellationToken token)
        {
            // aynı anda sadece 1 flush
            if (!flushingTopics.TryAdd(topic, 1))
                return;

            try
            {
                if (!topicBatches.TryGetValue(topic, out var currentBatch) || currentBatch.Count == 0)
                    return;

                // 🔥 ATOMIC SNAPSHOT
                var snapshot = new List<BaseLogDTO>(currentBatch);

                if (!topicBatches.TryUpdate(topic, new List<BaseLogDTO>(), currentBatch))
                    return;

                firstReceivedTimes.TryRemove(topic, out _);

                var success = await SendBatchAsync(topic, snapshot);

                if (!success)
                {
                    // 🔥 SAME BATCH RETRY
                    foreach (var log in snapshot)
                        await queue.AddCollection(log);
                }
            }
            finally
            {
                flushingTopics.TryRemove(topic, out _);
            }
        }

        // 🔹 KAFKA SEND (ALL OR NOTHING)
        private async Task<bool> SendBatchAsync(string topic, List<BaseLogDTO> batch)
        {
            try
            {
                var failed = await producerService.ProduceBatchAsync(topic, batch);

                if (failed.Count == 0)
                {
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"{topic} → {batch.Count} log gönderildi");
                    return true;
                }

                Interlocked.Exchange(ref kafkaConnected, 0);
                return false;
            }
            catch (Exception ex)
            {
                Interlocked.Exchange(ref kafkaConnected, 0);
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"Kafka send error: {ex.Message}");
                return false;
            }
            finally
            {
                Console.ResetColor();
            }
        }

        // 🔹 KAFKA HEALTH LOOP
        private async Task KafkaHealthLoopAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    var alive = kafkaMetadataService.IsKafkaAlive();
                    Interlocked.Exchange(ref kafkaConnected, alive ? 1 : 0);
                }
                catch
                {
                    Interlocked.Exchange(ref kafkaConnected, 0);
                }

                await Task.Delay(3000, token);
            }
        }
    }
}

