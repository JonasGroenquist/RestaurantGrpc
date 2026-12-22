using Microsoft.EntityFrameworkCore;
using RestaurantService.Data;
using RestaurantService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddGrpc();
builder.Services.AddGrpcReflection();
builder.Services.AddDbContextFactory<RestaurantDbContext>((services, options) =>
    options.UseSqlite(services.GetRequiredService<IConfiguration>().GetConnectionString("RestaurantDb")));
builder.Services.AddSingleton<KitchenService>();

var app = builder.Build();

// Creates the database file and tables the first time the service runs.
using (var db = app.Services.GetRequiredService<IDbContextFactory<RestaurantDbContext>>().CreateDbContext())
    db.Database.EnsureCreated();

// CSRF: the service uses no cookies, and neither CORS nor gRPC-Web is enabled,
// so a website cannot call it through a visitor's browser.
app.MapGrpcService<RestaurantGrpcService>();

// Reflection lets Postman discover the operations without importing the .proto file.
if (app.Environment.IsDevelopment())
    app.MapGrpcReflectionService();

app.Run();

// Makes Program visible to the test project.
public partial class Program;
