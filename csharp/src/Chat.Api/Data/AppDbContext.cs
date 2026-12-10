using Microsoft.EntityFrameworkCore;

namespace Chat.Api.Data;

/// <summary>Контекст базы профилей на SQLite. Схема создаётся EnsureCreated, начальные профили — из конфигурации.</summary>
public sealed class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<UserProfile> Profiles => Set<UserProfile>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<UserProfile>(entity =>
        {
            entity.HasKey(profile => profile.UserId);
            entity.Property(profile => profile.Login).IsRequired();
            entity.Property(profile => profile.DisplayName).IsRequired();
            entity.HasIndex(profile => profile.Login).IsUnique();
        });
    }
}
