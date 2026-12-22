using Microsoft.EntityFrameworkCore;
using RestaurantService.Data;
using RestaurantService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();
builder.Services.AddGrpcReflection(); // Lets Postman find the operations by itself.
builder.Services.AddDbContextFactory<RestaurantDbContext>(options =>
    options.UseSqlite(builder.Configuration.GetConnectionString("RestaurantDb")));

var app = builder.Build();

// Creates the database file and tables if they don't exist yet.
using (var db = app.Services.GetRequiredService<IDbContextFactory<RestaurantDbContext>>().CreateDbContext())
    db.Database.EnsureCreated();

app.MapGrpcService<RestaurantGrpcService>();
app.MapGrpcReflectionService();

app.Run();
