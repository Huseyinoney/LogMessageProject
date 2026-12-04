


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
//        private readonly IHealthStateService healthStateService;

//        // 0 = disconnected, 1 = connected
//        private int kafkaConnected = 0;

//        private const int BatchSize = 1000;
//        private static readonly TimeSpan MaxWaitTime = TimeSpan.FromSeconds(15);
//        private static readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(5);

//        // private readonly ConcurrentDictionary<string, List<BaseLogDTO>> topicBatches = new();
//        private readonly ConcurrentDictionary<string, ConcurrentQueue<BaseLogDTO>> topicBatches = new();
//        private readonly ConcurrentDictionary<string, DateTime> firstReceivedTimes = new();

//        // flush guard (0 = idle, 1 = flushing)
//        private readonly ConcurrentDictionary<string, int> flushingTopics = new();

//        public BlockingCollectionBackgroundService(
//            IBlockingCollection<BaseLogDTO> queue,
//            IProducerService producerService,
//            IKafkaMetadataService kafkaMetadataService,
//            IHealthStateService healthStateService)
//        {
//            this.queue = queue;
//            this.producerService = producerService;
//            this.kafkaMetadataService = kafkaMetadataService;
//            this.healthStateService = healthStateService;
//        }

//        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
//        {
//            var consumer = Task.Run(() => ProcessQueueAsync(stoppingToken), stoppingToken);
//            var timer = Task.Run(() => PeriodicFlushAsync(stoppingToken), stoppingToken);
//            var kafkaHealth = Task.Run(() => KafkaHealthLoopAsync(stoppingToken), stoppingToken);

//            await Task.WhenAll(consumer, timer, kafkaHealth);
//        }

//        // 🔹 QUEUE CONSUMER
//        private async Task ProcessQueueAsync(CancellationToken token)
//        {
//            while (!token.IsCancellationRequested)
//            {
//                try
//                {
//                    if (Volatile.Read(ref kafkaConnected) == 0)
//                    {
//                        await Task.Delay(500, token);
//                        continue;
//                    }

//                    var item = await queue.DeleteFromCollection(token);
//                    if (item == null) continue;

//                    var topic = item.MessageSource;

//                    //var batch = topicBatches.GetOrAdd(topic, _ => new List<BaseLogDTO>());
//                    //batch.Add(item);

//                    var batch = topicBatches.GetOrAdd(
//    topic,
//    _ => new ConcurrentQueue<BaseLogDTO>());

//                    batch.Enqueue(item);

//                    firstReceivedTimes.TryAdd(topic, DateTime.UtcNow);

//                    if (batch.Count >= BatchSize)
//                        _ = TryFlushAsync(topic, token);
//                }
//                catch (OperationCanceledException) { break; }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($"ProcessQueue error: {ex}");
//                }
//            }
//        }

//        // 🔹 TIMER FLUSH
//        private async Task PeriodicFlushAsync(CancellationToken token)
//        {
//            while (!token.IsCancellationRequested)
//            {
//                try
//                {
//                    await Task.Delay(CheckInterval, token);

//                    if (Volatile.Read(ref kafkaConnected) == 0)
//                        continue;

//                    foreach (var kvp in firstReceivedTimes)
//                    {
//                        if (DateTime.UtcNow - kvp.Value >= MaxWaitTime)
//                            _ = TryFlushAsync(kvp.Key, token);
//                    }
//                }
//                catch (OperationCanceledException) { break; }
//                catch (Exception ex)
//                {
//                    Console.WriteLine($"PeriodicFlush error: {ex}");
//                }
//            }
//        }

//        // 🔹 ATOMIC FLUSH (LOCK YOK)
//        //private async Task TryFlushAsync(string topic, CancellationToken token)
//        //{
//        //    // aynı anda sadece 1 flush
//        //    if (!flushingTopics.TryAdd(topic, 1))
//        //        return;

//        //    try
//        //    {
//        //        if (!topicBatches.TryGetValue(topic, out var currentBatch) || currentBatch.Count == 0)
//        //            return;

//        //        // 🔥 ATOMIC SNAPSHOT
//        //        var snapshot = new List<BaseLogDTO>(currentBatch);

//        //        if (!topicBatches.TryUpdate(topic, new List<BaseLogDTO>(), currentBatch))
//        //            return;

//        //        firstReceivedTimes.TryRemove(topic, out _);

//        //        var success = await SendBatchAsync(topic, snapshot);

//        //        if (!success)
//        //        {
//        //            // 🔥 SAME BATCH RETRY
//        //            foreach (var log in snapshot)
//        //                await queue.AddCollection(log);
//        //        }
//        //    }
//        //    finally
//        //    {
//        //        flushingTopics.TryRemove(topic, out _);
//        //    }
//        //}

//        //private async Task TryFlushAsync(string topic, CancellationToken token)
//        //{
//        //    if (!flushingTopics.TryAdd(topic, 1))
//        //        return;

//        //    try
//        //    {
//        //        if (!topicBatches.TryGetValue(topic, out var currentBatch) ||
//        //            currentBatch.IsEmpty)
//        //            return;

//        //        var snapshot = new List<BaseLogDTO>();

//        //        while (currentBatch.TryDequeue(out var log))
//        //        {
//        //            snapshot.Add(log);

//        //            if (snapshot.Count >= BatchSize)
//        //                break;
//        //        }

//        //        if (snapshot.Count == 0)
//        //            return;

//        //        var success = await SendBatchAsync(topic, snapshot);

//        //        if (!success)
//        //        {
//        //            // Şimdilik mevcut retry mantığını koruyoruz.
//        //            foreach (var log in snapshot)
//        //                await queue.AddCollection(log);
//        //        }
//        //        else if (currentBatch.IsEmpty)
//        //        {
//        //            firstReceivedTimes.TryRemove(topic, out _);
//        //        }
//        //    }
//        //    finally
//        //    {
//        //        flushingTopics.TryRemove(topic, out _);
//        //    }
//        //}




//        private async Task TryFlushAsync(string topic, CancellationToken token)
//        {
//            if (!flushingTopics.TryAdd(topic, 1))
//                return;

//            try
//            {
//                if (!topicBatches.TryGetValue(topic, out var currentBatch) ||
//                    currentBatch.IsEmpty)
//                    return;

//                var snapshot = new List<BaseLogDTO>();

//                while (currentBatch.TryDequeue(out var log))
//                {
//                    snapshot.Add(log);

//                    if (snapshot.Count >= BatchSize)
//                        break;
//                }

//                if (snapshot.Count == 0)
//                    return;

//                // Yalnızca başarısız mesajları al
//                var failedLogs = await SendBatchAsync(topic, snapshot);

//                // Başarısız mesajları tekrar ana kuyruğa ekle
//                foreach (var log in failedLogs)
//                {
//                    await queue.AddCollection(log);
//                }

//                // Batch tamamen başarılıysa ve topic kuyruğu boşsa zamanı temizle
//                if (failedLogs.Count == 0 && currentBatch.IsEmpty)
//                {
//                    firstReceivedTimes.TryRemove(topic, out _);
//                }
//            }
//            finally
//            {
//                flushingTopics.TryRemove(topic, out _);
//            }
//        }


//        // 🔹 KAFKA SEND (ALL OR NOTHING)
//        //private async Task<bool> SendBatchAsync(string topic, List<BaseLogDTO> batch)
//        //{
//        //    try
//        //    {
//        //        var failed = await producerService.ProduceBatchAsync(topic, batch);

//        //        if (failed.Count == 0)
//        //        {
//        //            //Console.ForegroundColor = ConsoleColor.Green;
//        //          //  Console.WriteLine($"{topic} → {batch.Count} log gönderildi");
//        //            return true;
//        //        }

//        //        Interlocked.Exchange(ref kafkaConnected, 0);
//        //        return false;
//        //    }
//        //    catch (Exception ex)
//        //    {
//        //        Interlocked.Exchange(ref kafkaConnected, 0);
//        //        Console.ForegroundColor = ConsoleColor.Red;
//        //        Console.WriteLine($"Kafka send error: {ex.Message}");
//        //        return false;
//        //    }
//        //    finally
//        //    {
//        //        Console.ResetColor();
//        //    }
//        //}


//        private async Task<List<BaseLogDTO>> SendBatchAsync(string topic, List<BaseLogDTO> batch)
//        {
//            try
//            {
//                var failed = await producerService.ProduceBatchAsync(topic, batch);

//                if (failed.Count > 0)
//                    Interlocked.Exchange(ref kafkaConnected, 0);

//                return failed;
//            }
//            catch (Exception ex)
//            {
//                Interlocked.Exchange(ref kafkaConnected, 0);
//                Console.WriteLine($"Kafka send error: {ex.Message}");

//                return batch;
//            }
//        }


//        private async Task KafkaHealthLoopAsync(CancellationToken token)
//        {
//            while (!token.IsCancellationRequested)
//            {
//                try
//                {
//                    var health = healthStateService.Get();

//                    Interlocked.Exchange(
//                        ref kafkaConnected,
//                        health.Kafka ? 1 : 0);
//                }
//                catch
//                {
//                    Interlocked.Exchange(ref kafkaConnected, 0);
//                }

//                await Task.Delay(1000, token);
//            }
//        }
//    }
//}


//test


using Business.abstracts;
using DataAccess.Dto.BaseLog;
using System.Collections.Concurrent;

namespace WebAPI.APIBackgroundService
{
    public class BlockingCollectionBackgroundService : BackgroundService
    {
        private readonly IBlockingCollection<BaseLogDTO> queue;
        private readonly IProducerService producerService;
        private readonly IHealthStateService healthStateService;

        // 0 = disconnected, 1 = connected
        private int kafkaConnected = 0;

        private const int BatchSize = 1000;

        private static readonly TimeSpan MaxWaitTime =
            TimeSpan.FromSeconds(15);

        private static readonly TimeSpan CheckInterval =
            TimeSpan.FromSeconds(5);

        private sealed class TopicBatch
        {
            public ConcurrentQueue<QueuedLog> Queue { get; } = new();

            public int Count;
        }

        private sealed record QueuedLog(
            BaseLogDTO Log,
            DateTime EnqueuedAt);

        private readonly ConcurrentDictionary<string, TopicBatch>
            topicBatches = new();

        // Aynı topic için yalnızca bir flush çalışır.
        private readonly ConcurrentDictionary<string, int>
            flushingTopics = new();

        public BlockingCollectionBackgroundService(
            IBlockingCollection<BaseLogDTO> queue,
            IProducerService producerService,
            IHealthStateService healthStateService)
        {
            this.queue = queue;
            this.producerService = producerService;
            this.healthStateService = healthStateService;
        }

        protected override async Task ExecuteAsync(
            CancellationToken stoppingToken)
        {
            var consumer = ProcessQueueAsync(stoppingToken);
            var timer = PeriodicFlushAsync(stoppingToken);
            var kafkaHealth = KafkaHealthLoopAsync(stoppingToken);

            await Task.WhenAll(consumer, timer, kafkaHealth);
        }

        // QUEUE CONSUMER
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

                    if (item == null)
                        continue;

                    var topic = item.MessageSource;

                    var batch = topicBatches.GetOrAdd(
                        topic,
                        _ => new TopicBatch());

                    Interlocked.Increment(ref batch.Count);

                    batch.Queue.Enqueue(
                        new QueuedLog(item, DateTime.UtcNow));

                    if (Volatile.Read(ref batch.Count) >= BatchSize)
                    {
                        _ = TryFlushAsync(topic, false, token);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"ProcessQueue error: {ex}");
                }
            }
        }

        // TIMER FLUSH
        private async Task PeriodicFlushAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(CheckInterval, token);

                    if (Volatile.Read(ref kafkaConnected) == 0)
                        continue;

                    foreach (var kvp in topicBatches)
                    {
                        if (kvp.Value.Queue.TryPeek(out var oldestLog) &&
                            DateTime.UtcNow - oldestLog.EnqueuedAt >= MaxWaitTime)
                        {
                            _ = TryFlushAsync(kvp.Key, true, token);
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"PeriodicFlush error: {ex}");
                }
            }
        }

        // BATCH FLUSH
        private async Task TryFlushAsync(
            string topic,
            bool flushPartial,
            CancellationToken token)
        {
            if (!flushingTopics.TryAdd(topic, 1))
                return;

            try
            {
                if (!topicBatches.TryGetValue(
                    topic,
                    out var currentBatch))
                    return;

                while (!token.IsCancellationRequested &&
                       Volatile.Read(ref kafkaConnected) == 1)
                {
                    int count = Volatile.Read(ref currentBatch.Count);

                    // Normal durumda yalnızca 1000 mesajı gönder.
                    // Timer tetiklediyse 1000'den az mesaj da gönderilebilir.
                    if (count < BatchSize && (!flushPartial || count == 0))
                        break;

                    var snapshot = new List<BaseLogDTO>(BatchSize);

                    while (snapshot.Count < BatchSize &&
                           currentBatch.Queue.TryDequeue(out var queuedLog))
                    {
                        snapshot.Add(queuedLog.Log);

                        Interlocked.Decrement(ref currentBatch.Count);
                    }

                    if (snapshot.Count == 0)
                        break;

                    var failedLogs = await SendBatchAsync(
                        topic,
                        snapshot);

                    // Başarısız mesajları tekrar ana kuyruğa ekle.
                    foreach (var log in failedLogs)
                    {
                        await queue.AddCollection(log);
                    }

                    // Kafka bağlantısı kesildiyse yeni batch gönderme.
                    if (failedLogs.Count > 0)
                        break;

                    // Kalan mesaj sayısı 1000'den azsa normal flush
                    // için bekle; timer süresi dolduğunda gönderilir.
                    if (Volatile.Read(ref currentBatch.Count) < BatchSize)
                        break;
                }
            }
            catch (OperationCanceledException)
            {
                // Uygulama kapanıyor.
            }
            catch (Exception ex)
            {
                Console.WriteLine($"TryFlush error: {ex}");
            }
            finally
            {
                flushingTopics.TryRemove(topic, out _);
            }
        }

        // KAFKA SEND
        private async Task<List<BaseLogDTO>> SendBatchAsync(
            string topic,
            List<BaseLogDTO> batch)
        {
            try
            {
                var failed = await producerService.ProduceBatchAsync(
                    topic,
                    batch);

                if (failed.Count > 0)
                {
                    Interlocked.Exchange(ref kafkaConnected, 0);
                }

                return failed;
            }
            catch (Exception ex)
            {
                Interlocked.Exchange(ref kafkaConnected, 0);

                Console.WriteLine($"Kafka send error: {ex.Message}");

                return batch;
            }
        }

        // KAFKA HEALTH
        private async Task KafkaHealthLoopAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    var health = healthStateService.Get();

                    Interlocked.Exchange(
                        ref kafkaConnected,
                        health.Kafka ? 1 : 0);
                }
                catch
                {
                    Interlocked.Exchange(ref kafkaConnected, 0);
                }

                await Task.Delay(1000, token);
            }
        }
    }
}








