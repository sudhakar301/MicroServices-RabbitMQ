# MicroServices-RabbitMQ

## ASP.NET Core API

A minimal ASP.NET Core Web API is available at `src/MicroServices.RabbitMQ.Api`.

### Run

```bash
dotnet run --project src/MicroServices.RabbitMQ.Api
```

In the Development environment, Swagger UI is available at
`http://localhost:5254/swagger`. The API exposes `GET /health`, which returns
the current service health status.
