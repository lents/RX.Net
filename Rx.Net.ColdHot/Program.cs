using System.Reactive.Disposables;
using System.Reactive.Linq;

public class Program
{
    public static async Task Main(string[] args)
    {
        while (true)
        {
            Console.Clear();
            Console.WriteLine("Select a Cold vs Hot Observables example to run:");
            Console.WriteLine("1. The Cold Observable Trap");
            Console.WriteLine("2. The Hot Observable Fix (Publish + RefCount)");
            Console.WriteLine("3. The Replay Operator (for late subscribers)");
            Console.WriteLine("Press any other key to exit.");
            Console.Write("Enter your choice: ");

            var keyInfo = Console.ReadKey();
            Console.WriteLine();

            switch (keyInfo.Key)
            {
                case ConsoleKey.D1:
                case ConsoleKey.NumPad1:
                    RunColdObservableTrap();
                    break;
                case ConsoleKey.D2:
                case ConsoleKey.NumPad2:
                    RunHotObservableFix();
                    break;
                case ConsoleKey.D3:
                case ConsoleKey.NumPad3:
                    await RunReplayExample();
                    break;
                default:
                    Console.WriteLine("Exiting application.");
                    return;
            }

            Console.WriteLine("\nExample finished. Press any key to return to the menu.");
            Console.ReadKey();
        }
    }

    public static void RunColdObservableTrap()
    {
        Console.WriteLine("\n--- Running The Cold Observable Trap ---");
        Console.WriteLine("Each subscription triggers a new execution of the expensive operation.");

        // 1. Симуляция "Холодного" запроса (имитация HTTP вызова)
        IObservable<int> GetHeavyReport()
        {
            return Observable.Create<int>(async observer =>
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"[DB] Connecting to database... (Expensive Operation)");
                Console.ResetColor();

                // Эмуляция задержки
                await Task.Delay(1000);

                observer.OnNext(100);
                observer.OnNext(200);
                observer.OnCompleted();

                return Disposable.Empty;
            });
        }

        // 2. Использование
        var reportStream = GetHeavyReport();

        Console.WriteLine("\n--- Widget 1 Subscribes ---");
        // Виджет Графика подписывается
        var sub1 = reportStream.Subscribe(
            val => Console.WriteLine($"[Widget 1] Got: {val}"),
            () => Console.WriteLine("[Widget 1] Completed.")
        );

        // Let the first subscription run for a bit
        Thread.Sleep(1500);

        Console.WriteLine("\n--- Widget 2 Subscribes ---");
        // Виджет Таблицы подписывается на ТОТ ЖЕ объект reportStream
        var sub2 = reportStream.Subscribe(
            val => Console.WriteLine($"[Widget 2] Got: {val}"),
            () => Console.WriteLine("[Widget 2] Completed.")
        );

        // Wait for the second subscription to complete
        Thread.Sleep(1500);

        sub1.Dispose();
        sub2.Dispose();
    }

    public static void RunHotObservableFix()
    {
        Console.WriteLine("\n--- Running The Hot Observable Fix ---");
        Console.WriteLine("The expensive operation is shared and runs only once for all subscribers.");

        // --- The FIX (Исправление) ---
        var sharedReportStream = GetHeavyReport()
            .Publish()      // 1. Делаем Multicast (расшариваем)
            .RefCount();    // 2. Управляем подключением (авто-старт/стоп)
                            // .Share(); // Можно заменить две строки выше на одну .Share()

        Console.WriteLine("\n--- Both Widgets Subscribe ---");

        // ВАЖНО: Подписываемся почти одновременно
        var sub1 = sharedReportStream.Subscribe(
            v => Console.WriteLine($"[Widget 1] Got: {v}"),
            () => Console.WriteLine("[Widget 1] Completed.")
        );
        var sub2 = sharedReportStream.Subscribe(
            v => Console.WriteLine($"[Widget 2] Got: {v}"),
            () => Console.WriteLine("[Widget 2] Completed.")
        );

        // Wait for the shared subscription to complete
        Thread.Sleep(1500);

        sub1.Dispose();
        sub2.Dispose();
    }

    public static async Task RunReplayExample()
    {
        Console.WriteLine("\n--- Running The Replay Operator Example ---");
        Console.WriteLine("A late subscriber instantly gets the last emitted value.");

        // Сценарий: Статус подключения (Connected/Disconnected)
        var statusStream = Observable.Interval(TimeSpan.FromSeconds(1))
            .Select(i => $"Status Active #{i+1}")
            .Replay(1)      // Помни последнее значение!
            .RefCount();

        // 1. Кто-то запустил поток
        Console.WriteLine("\n--- Early Subscriber Joins ---");
        var sub1 = statusStream.Subscribe(x => Console.WriteLine($"Early Sub: {x}"));

        // Ждем... поток выдал значение
        await Task.Delay(1500);

        // 2. Приходит опоздавший (Late Subscriber)
        Console.WriteLine("\n--- Late Subscriber Joins ---");
        // Без Replay он бы ждал следующей секунды.
        // С Replay он МГНОВЕННО получит последнее известное значение.
        var sub2 = statusStream.Subscribe(x => Console.WriteLine($"Late Sub: {x}"));
        
        // Let it run for another cycle to show both get the new value
        await Task.Delay(1500);

        sub1.Dispose();
        sub2.Dispose();
        Console.WriteLine("\nSubscriptions disposed.");
    }

    // This helper method is used by multiple examples
    private static IObservable<int> GetHeavyReport()
    {
        return Observable.Create<int>(async observer =>
        {
            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[DB] Connecting to database... (Expensive Operation)");
            Console.ResetColor();

            // Эмуляция задержки
            await Task.Delay(1000);

            observer.OnNext(100);
            observer.OnNext(200);
            observer.OnCompleted();

            return Disposable.Empty;
        });
    }
}
