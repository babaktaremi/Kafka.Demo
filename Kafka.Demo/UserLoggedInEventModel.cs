namespace Kafka.Demo;

public record UserLoggedInEventModel(Guid UserId,string UserName,int Age=0);