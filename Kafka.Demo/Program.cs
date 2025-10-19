using System.Text.Json;
using Confluent.Kafka;
using Kafka.Demo;
using KafkaFlow;
using KafkaFlow.Producers;
using KafkaFlow.Serializer;
using Scalar.AspNetCore;
using Acks = Confluent.Kafka.Acks;
using AutoOffsetReset = KafkaFlow.AutoOffsetReset;

var builder = WebApplication.CreateBuilder(args);


builder.Services.AddKafka(configurationBuilder =>
    configurationBuilder
        .UseConsoleLog()
        .AddCluster(cluster =>
    {
        cluster.WithName("DemoCluster");
        cluster.WithBrokers(["localhost:9092","localhost:9094","localhost:9096"]);
        cluster.WithSchemaRegistry(config =>
        {
            config.Url = "http://localhost:8081";
        });
        cluster.CreateTopicIfNotExists("demo-topic",3,3);
        cluster.AddConsumer(consumerConfig =>
        {
            consumerConfig.WithName("DemoConsumer");
            consumerConfig.WithGroupId("demo-consumer-group");
            consumerConfig.Topic("demo-topic");
            consumerConfig.WithAutoCommitIntervalMs(1000);
            consumerConfig.WithBufferSize(10);
            consumerConfig.WithWorkersCount(1);
            consumerConfig.WithAutoOffsetReset(AutoOffsetReset.Earliest);
            consumerConfig.AddMiddlewares(middlewareConfigurationBuilder =>
            {
                middlewareConfigurationBuilder.AddSchemaRegistryJsonSerializer<UserLoggedInEventModel>();
                middlewareConfigurationBuilder.AddTypedHandlers(handlerConfigurationBuilder =>
                {
                    handlerConfigurationBuilder.AddHandler<UserLoggedInMessageHandler>();
                });
            });
            consumerConfig.WithManualMessageCompletion();
            consumerConfig.WithConsumerConfig(new ConsumerConfig
            {
                PartitionAssignmentStrategy = PartitionAssignmentStrategy.RoundRobin
            });
        });

        cluster.AddProducer("demo-producer", producerConfigurationBuilder =>
        {
            producerConfigurationBuilder.DefaultTopic("demo-topic");
            producerConfigurationBuilder.WithAcks(KafkaFlow.Acks.All);

            producerConfigurationBuilder.AddMiddlewares(middlewareConfigurationBuilder =>
            {
                middlewareConfigurationBuilder.AddSchemaRegistryJsonSerializer<UserLoggedInMessageHandler>();
            });
        });
    }));

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.MapScalarApiReference();
}

app.MapPost("/UserLoggedIn", async (IProducerAccessor producerAccessor) =>
{
    var producer=producerAccessor.GetProducer("demo-producer");

    var userId = Guid.NewGuid();

    await producer.ProduceAsync(userId.ToString(), new UserLoggedInEventModel(userId, "Bobby"));
});

app.UseHttpsRedirection();

var kafkaBus = app.Services.CreateKafkaBus();

await kafkaBus.StartAsync();

app.Run();