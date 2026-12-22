using Microsoft.EntityFrameworkCore;
using RestaurantService.Protos;

namespace RestaurantService.Data;

public class OrderEntity
{
    public int Id { get; set; }
    public int TableNumber { get; set; }
    public OrderStatus Status { get; set; }
    public DateTime CreatedAtUtc { get; set; }
    public List<OrderItemEntity> Items { get; set; } = [];
    public List<StatusHistoryEntity> History { get; set; } = [];
}

public class OrderItemEntity
{
    public int Id { get; set; }
    public int OrderId { get; set; }
    public required string Dish { get; set; }
    public int Quantity { get; set; }
}

public class StatusHistoryEntity
{
    public int Id { get; set; }
    public int OrderId { get; set; }
    public OrderStatus Status { get; set; }
    public DateTime ChangedAtUtc { get; set; }
}

public class RestaurantDbContext(DbContextOptions<RestaurantDbContext> options) : DbContext(options)
{
    public DbSet<OrderEntity> Orders => Set<OrderEntity>();
    public DbSet<OrderItemEntity> OrderItems => Set<OrderItemEntity>();
    public DbSet<StatusHistoryEntity> OrderStatusHistory => Set<StatusHistoryEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OrderEntity>().HasMany(o => o.Items).WithOne().HasForeignKey(i => i.OrderId);
        modelBuilder.Entity<OrderEntity>().HasMany(o => o.History).WithOne().HasForeignKey(h => h.OrderId);

        // Store statuses as text ("Pending") instead of numbers, so the tables are easy to read.
        modelBuilder.Entity<OrderEntity>().Property(o => o.Status).HasConversion<string>();
        modelBuilder.Entity<StatusHistoryEntity>().Property(h => h.Status).HasConversion<string>();
    }
}
