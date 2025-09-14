using KafkaFlow;

namespace Kafka.Demo;

public class UserLoggedInMessageHandler(ILogger<UserLoggedInMessageHandler> logger):IMessageHandler<UserLoggedInEventModel>
{
    public Task Handle(IMessageContext context, UserLoggedInEventModel message)
    {
        logger.LogWarning("User With ID {id} and user name {userName} has logged in ", message.UserId, message.UserName);
        
        context.ConsumerContext.Complete();
        return Task.CompletedTask;
    }
}