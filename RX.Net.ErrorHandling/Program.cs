using System;
using System.Reactive.Disposables;
using System.Reactive.Linq;

public class Program
{
    private static int _counter = 0;

    public static void Main(string[] args)
    {
        while (true)
        {
            Console.Clear();
            Console.WriteLine("Select an error handling example to run:");
            Console.WriteLine("1. Unhandled Error (Stream Termination)");
            Console.WriteLine("2. Catch Operator Example");
            Console.WriteLine("3. RetryWhen Operator Example");
            Console.WriteLine("4. Resilient Stream (Retry then Catch)");
            Console.WriteLine("Press any other key to exit.");
            Console.Write("Enter your choice: ");

            var keyInfo = Console.ReadKey();
            Console.WriteLine();

            switch (keyInfo.Key)
            {
                case ConsoleKey.D1:
                case ConsoleKey.NumPad1:
                    RunUnhandledErrorExample();
                    break;
                case ConsoleKey.D2:
                case ConsoleKey.NumPad2:
                    RunCatchExample();
                    break;
                case ConsoleKey.D3:
                case ConsoleKey.NumPad3:
                    RunRetryWhenExample();
                    break;
                case ConsoleKey.D4:
                case ConsoleKey.NumPad4:
                    RunResilientStreamExample();
                    break;
                default:
                    Console.WriteLine("Exiting application.");
                    return;
            }

            Console.WriteLine("\nExample finished. Press any key to return to the menu.");
            Console.ReadKey();
        }
    }

    public static void RunUnhandledErrorExample()
    {
        Console.WriteLine("\n--- Running Unhandled Error Example ---");
        Console.WriteLine("The stream will terminate after the 3rd request fails. Press any key to stop.");
        _counter = 0; // Reset for the example

        // Запуск опроса раз в секунду
        var subscription = Observable.Interval(TimeSpan.FromSeconds(1))
            .SelectMany(_ => GetData())
            .Subscribe(
                data => Console.WriteLine($"Received: {data}"),
                err => Console.WriteLine($"CRITICAL FAILURE: {err.Message}"), // Сюда мы попадем
                () => Console.WriteLine("This will not be called because the stream errors out.")
            );

        Console.ReadKey();
        subscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    public static void RunCatchExample()
    {
        Console.WriteLine("\n--- Running Catch Example ---");
        Console.WriteLine("When an error occurs, it's caught and replaced with cached data. The stream continues.");
        _counter = 0; // Reset for the example

        var subscription = Observable.Interval(TimeSpan.FromSeconds(1))
            .SelectMany(_ =>
                GetData()
                    .Catch<string, Exception>(ex =>
                    {
                        Console.WriteLine($"[Handler] Error caught: {ex.Message}. Returning cached data.");
                        return Observable.Return("Cached Data"); // Подменяем ошибку на данные
                    })
            )
            .Subscribe(
                data => Console.WriteLine($"Received: {data}"),
                err => Console.WriteLine($"CRITICAL FAILURE: {err.Message}"), // This should not be hit
                () => Console.WriteLine("This will not be called until the subscription is disposed.")
            );

        Console.ReadKey();
        subscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    public static void RunRetryWhenExample()
    {
        Console.WriteLine("\n--- Running RetryWhen Example ---");
        Console.WriteLine("Demonstrates retrying a failed operation with exponential backoff.");
        _counter = 0; // Reset for the example

        var subscription = Observable.Interval(TimeSpan.FromSeconds(1))
            .SelectMany(_ =>
                GetData()
                    .RetryWhen(errors => errors
                        .Zip(Observable.Range(1, 3), (ex, attempt) => new { ex, attempt })
                        .SelectMany(t =>
                        {
                            var delay = TimeSpan.FromSeconds(Math.Pow(2, t.attempt)); // 2^1, 2^2, 2^3
                            Console.WriteLine($"[Handler] Error caught: {t.ex.Message}. Attempt #{t.attempt}. Wait {delay.TotalSeconds}s before retry...");
                            return Observable.Timer(delay);
                        })
                    )
            )
            .Subscribe(
                data => Console.WriteLine($"Received: {data}"),
                err => Console.WriteLine($"CRITICAL FAILURE after retries: {err.Message}"), // This will be hit if all retries fail
                () => Console.WriteLine("This will not be called until the subscription is disposed.")
            );

        Console.ReadKey();
        subscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    public static void RunResilientStreamExample()
    {
        Console.WriteLine("\n--- Running Resilient Stream Example ---");
        Console.WriteLine("The inner stream retries, then catches the error, allowing the outer stream to continue indefinitely.");
        _counter = 0; // Reset for the example

        // "Бессмертный" поток
        var subscription = Observable.Interval(TimeSpan.FromSeconds(1))
            .SelectMany(_ =>
                GetData()
                    .Retry(3) // Пытаемся починить локально (3 attempts total for each failure)
                    .Catch((Exception ex) =>
                    {
                        // Логируем, но НЕ роняем внешний поток
                        Console.WriteLine($"[Handler] Request failed completely after retries: {ex.Message}. Ignoring this tick.");
                        return Observable.Empty<string>(); // Возвращаем пустоту (игнорируем такт)
                    })
            )
            .Subscribe(
                data => Console.WriteLine($"UI Update: {data}"),
                err => Console.WriteLine("THIS SHOULD NEVER HAPPEN"), // Сюда мы никогда не попадем
                () => Console.WriteLine("This will not be called until the subscription is disposed.")
            );

        Console.ReadKey();
        subscription.Dispose();
        Console.WriteLine("Subscription disposed.");
    }

    // Имитация ненадежного сервиса
    private static IObservable<string> GetData()
    {
        return Observable.Create<string>(o =>
        {
            _counter++;
            Console.WriteLine($"[Server] Request #{_counter}");

            if (_counter == 3) // На 3-й раз сервер падает
            {
                o.OnError(new Exception("500 Internal Server Error"));
            }
            else
            {
                o.OnNext($"Data {_counter}");
                o.OnCompleted();
            }
            return Disposable.Empty;
        });
    }
}
