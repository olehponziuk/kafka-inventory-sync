using Consumer;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<InventoryStore>();
builder.Services.AddSingleton<KafkaWorker>();
builder.Services.AddHostedService(p => p.GetRequiredService<KafkaWorker>());
builder.Services.AddControllers();
builder.Services.AddSwaggerGen();

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI(o => o.EnableTryItOutByDefault());
app.MapControllers();
app.Run();
