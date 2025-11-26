using System.Reactive.Linq;
using System.Reactive.Subjects;

public class Program
{
    public static void Main(string[] args)
    {
        while (true)
        {
            Console.Clear();
            Console.WriteLine("Select an example to run:");
            Console.WriteLine("1. Buffering and Sampling Example");
            Console.WriteLine("2. GroupBy and Moving Average Example");
            Console.WriteLine("3. Switch Operator Example");
            Console.WriteLine("Press any other key to exit.");
            Console.Write("Enter your choice: ");

            var keyInfo = Console.ReadKey();
            Console.WriteLine(); 

            switch (keyInfo.Key)
            {
                case ConsoleKey.D1:
                case ConsoleKey.NumPad1:
                    RunBufferingExample();
                    break;
                case ConsoleKey.D2:
                case ConsoleKey.NumPad2:
                    RunMovingAverageExample();
                    break;
                case ConsoleKey.D3:
                case ConsoleKey.NumPad3:
                    RunSwitchExample();
                    break;
                default:
                    Console.WriteLine("Exiting application.");
                    return;
            }

            Console.WriteLine("\nExample finished. Press any key to return to the menu.");
            Console.ReadKey();
        }
    }

    public static void RunBufferingExample()
    {
        Console.WriteLine("\n--- Running Buffering and Sampling Example ---");
        Console.WriteLine("Demonstrates UI throttling and database batching. Press any key to stop.");

        // Источник бешеного потока данных (High Frequency Trading)
        var priceStream = Observable.Interval(TimeSpan.FromMilliseconds(50))
            .Select(i => new { Price = 100 + i + new Random().Next(-5, 5), Symbol = "BTC" });

        // Решение: Throttle (в Rx.NET часто используется Sample для этого поведения)
        var uiSubscription = priceStream
            .Sample(TimeSpan.FromMilliseconds(500)) // Берем последнее значение каждые 500мс
            .Subscribe(p => Console.WriteLine($"[UI Update] BTC: {p.Price}"));

        // Задача: Сохранять трейды в БД, но не чаще раза в 2 секунды или по накоплению 10 записей.
        var dbSubscription = priceStream
            .Buffer(TimeSpan.FromSeconds(2), 10) // Магия гибридного условия
            .Where(batch => batch.Any()) // Отсекаем пустые пачки, если торгов не было
            .Subscribe(batch =>
            {
                Console.WriteLine($"[DB Save] Saving {batch.Count} records in one transaction...");
                // In a real application, you would save the batch to the database here.
            });

        Console.ReadKey();

        // It's good practice to dispose of subscriptions when they are no longer needed.
        uiSubscription.Dispose();
        dbSubscription.Dispose();
        Console.WriteLine("Subscriptions disposed.");
    }

    public static void RunMovingAverageExample()
    {
        Console.WriteLine("\n--- Running GroupBy and Moving Average Example ---");
        Console.WriteLine("Calculates a running average for different symbols. Press any key to stop.");

        var mixedStream = Observable.Interval(TimeSpan.FromMilliseconds(100))
            .Select(i => new {
                Symbol = i % 2 == 0 ? "BTC" : "ETH",
                Price = 1000 + i
            });

        var movingAverageSubscription = mixedStream
            .GroupBy(trade => trade.Symbol) // 1. Разделяем на ручейки по ключу
            .SelectMany(groupStream =>      // 2. Обрабатываем каждый ручеек отдельно
                groupStream
                    .Buffer(3, 1) // Скользящее окно (Moving Average)
                    .Select(b => new
                    {
                        Symbol = groupStream.Key,
                        AvgPrice = b.Average(x => x.Price)
                    })
            )
            .Subscribe(x => Console.WriteLine($"Running Average for {x.Symbol}: {x.AvgPrice:F2}"));

        Console.ReadKey();
        
        movingAverageSubscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    public static void RunSwitchExample()
    {
        Console.WriteLine("\n--- Running Switch Operator Example ---");
        Console.WriteLine("Demonstrates canceling previous requests on new input.");
        Console.WriteLine("Simulating a user quickly clicking to load 'BTC', then 'ETH'.");
        
        // Поток кликов пользователя
        var userClicks = new Subject<string>();

        // ПРАВИЛЬНО: Switch (SwitchMap)
        var switchSubscription = userClicks
            .Select(symbol => LoadHistory(symbol)) // Проецируем клик в Observable (задачу)
            .Switch() // Если прилетел новый Observable, старый убиваем
            .Subscribe(result => Console.WriteLine($"<-- UI Show: {result}"));

        // Сценарий
        Console.WriteLine("\n> Clicking on BTC (slow request)...");
        userClicks.OnNext("BTC"); // Тяжелый, долгий
        Thread.Sleep(100); // User doesn't wait
        Console.WriteLine("> Clicking on ETH (fast request)...");
        userClicks.OnNext("ETH"); // Быстрый

        Console.WriteLine("\nPress any key to stop the example.");
        Console.ReadKey();
        
        switchSubscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    static IObservable<string> LoadHistory(string symbol)
    {
        return Observable.Create<string>(async (observer, cancel) =>
        {
            Console.WriteLine($"--> Requesting {symbol}...");
            try
            {
                await Task.Delay(symbol == "BTC" ? 2000 : 500, cancel); // BTC грузится долго!
                if (!cancel.IsCancellationRequested)
                {
                    observer.OnNext($"History Data for {symbol}");
                    observer.OnCompleted();
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine($"!!! Request for {symbol} was cancelled.");
            }
        });
    }
}
