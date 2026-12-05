using Microsoft.EntityFrameworkCore;
using Producer;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<AppDbContext>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Postgres")));
builder.Services.AddSingleton<KafkaPublisher>();
builder.Services.AddHostedService<SyncWorker>();
builder.Services.AddControllers();
builder.Services.AddSwaggerGen();

var app = builder.Build();
using (var scope = app.Services.CreateScope())
{
    scope.ServiceProvider.GetRequiredService<AppDbContext>().Database.EnsureCreated();
}

app.UseSwagger();
app.UseSwaggerUI(o => o.EnableTryItOutByDefault());
app.MapControllers();
app.Run();
