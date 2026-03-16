using Business.abstracts;
using Business.concreate;
using DataAccess.Dto.BaseLog;
using WebAPI.APIBackgroundService;

//var builder = WebApplication.CreateBuilder(args);

//builder.WebHost.UseUrls(builder.Configuration.GetValue<string>("URLS"));

//builder.Services.AddHttpClient();
//builder.Services.AddControllers();
//builder.Services.AddEndpointsApiExplorer();
//builder.Services.AddSwaggerGen();
//builder.Services.AddSingleton<IBlockingCollection<BaseLogDTO>, BlockingCollectionService>();
//builder.Services.AddSingleton<IProducerService, ProducerService>();
//builder.Services.AddSingleton<IKafkaMetadataService, KafkaMetadataService>();
//builder.Services.AddSingleton<IKafkaTopicValidator, KafkaTopicValidator>();

//builder.Services.AddHostedService<BlockingCollectionBackgroundService>();
//builder.Services.AddCors(options =>
//{
//    options.AddPolicy(name: "CorsPolicy", builder =>
//    {
//        builder.WithOrigins().AllowAnyHeader().AllowAnyMethod().AllowCredentials();
//    });
//});
//var app = builder.Build();
//if (app.Environment.IsDevelopment())
//{
//    app.UseSwagger();
//    app.UseSwaggerUI();
//}
//app.UseHttpsRedirection();
//app.UseCors("CorsPolicy");
//app.UseAuthorization();
//app.MapControllers();
//app.Run();




var builder = WebApplication.CreateBuilder(args);

builder.WebHost.UseUrls(builder.Configuration.GetValue<string>("URLS"));

builder.Services.AddHttpClient();
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddSingleton<IBlockingCollection<BaseLogDTO>, BlockingCollectionService>();
builder.Services.AddSingleton<IProducerService, ProducerService>();
builder.Services.AddSingleton<IKafkaMetadataService, KafkaMetadataService>();
builder.Services.AddSingleton<IKafkaTopicValidator, KafkaTopicValidator>();

builder.Services.AddHostedService<BlockingCollectionBackgroundService>();

builder.Services.AddCors(options =>
{
    options.AddPolicy("CorsPolicy", policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyHeader()
              .AllowAnyMethod();
    });
});

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

// ❌ app.UseHttpsRedirection();  <-- KALDIRILDI

app.UseCors("CorsPolicy");
app.UseAuthorization();
app.MapControllers();
app.Run();

//using System.Net;
//using System.Net.NetworkInformation;
//using System.Net.Sockets;

//var builder = WebApplication.CreateBuilder(args);

//// ✅ Aktif IPv4 adresini al
//string ipAddress = GetLocalIPv4();

//// Portu config’ten al (yoksa fallback)
//var port = builder.Configuration.GetValue<int?>("PORT") ?? 3404;

//// ✅ Dinlenecek URL
//var url = $"http://{ipAddress}:{port}";

//builder.WebHost.UseUrls(url);

//builder.Services.AddHttpClient();
//builder.Services.AddControllers();
//builder.Services.AddEndpointsApiExplorer();
//builder.Services.AddSwaggerGen();

//builder.Services.AddSingleton<IBlockingCollection<BaseLogDTO>, BlockingCollectionService>();
//builder.Services.AddSingleton<IProducerService, ProducerService>();
//builder.Services.AddSingleton<IKafkaMetadataService, KafkaMetadataService>();
//builder.Services.AddSingleton<IKafkaTopicValidator, KafkaTopicValidator>();

//builder.Services.AddHostedService<BlockingCollectionBackgroundService>();

//builder.Services.AddCors(options =>
//{
//    options.AddPolicy("CorsPolicy", policy =>
//    {
//        policy.AllowAnyOrigin()
//              .AllowAnyHeader()
//              .AllowAnyMethod();
//    });
//});

//var app = builder.Build();

//if (app.Environment.IsDevelopment())
//{
//    app.UseSwagger();
//    app.UseSwaggerUI();
//}

//app.UseCors("CorsPolicy");
//app.UseAuthorization();
//app.MapControllers();

//Console.WriteLine($"API started on {url}");

//app.Run();


//// =======================
//// 🔽 HELPER METHOD
//// =======================
//static string GetLocalIPv4()
//{
//    foreach (var ni in NetworkInterface.GetAllNetworkInterfaces())
//    {
//        if (ni.OperationalStatus != OperationalStatus.Up)
//            continue;

//        if (ni.NetworkInterfaceType == NetworkInterfaceType.Loopback)
//            continue;

//        var ipProps = ni.GetIPProperties();

//        foreach (var addr in ipProps.UnicastAddresses)
//        {
//            if (addr.Address.AddressFamily == AddressFamily.InterNetwork)
//            {
//                return addr.Address.ToString();
//            }
//        }
//    }

//    throw new Exception("Aktif IPv4 adresi bulunamadı.");
//}
