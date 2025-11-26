using System;
using System.Diagnostics;
using System.Linq;
using System.Reactive;
using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Threading;
using Microsoft.Reactive.Testing;

public class Program
{
    public static void Main(string[] args)
    {
        while (true)
        {
            Console.Clear();
            Console.WriteLine("Select a Best Practice example to run:");
            Console.WriteLine("1. Subscription Management with CompositeDisposable");
            Console.WriteLine("2. Lifetime Management with TakeUntil");
            Console.WriteLine("3. Auto-unsubscribe with TakeWhile");
            Console.WriteLine("4. Debugging with the 'Do' Operator");
            Console.WriteLine("5. Unit Testing with TestScheduler");
            Console.WriteLine("6. Switching Context with ObserveOn");
            Console.WriteLine("7. Combining SubscribeOn and ObserveOn");
            Console.WriteLine("Press any other key to exit.");
            Console.Write("Enter your choice: ");

            var keyInfo = Console.ReadKey();
            Console.WriteLine();

            switch (keyInfo.Key)
            {
                case ConsoleKey.D1:
                case ConsoleKey.NumPad1:
                    RunCompositeDisposableExample();
                    break;
                case ConsoleKey.D2:
                case ConsoleKey.NumPad2:
                    RunTakeUntilExample();
                    break;
                case ConsoleKey.D3:
                case ConsoleKey.NumPad3:
                    RunTakeWhileExample();
                    break;
                case ConsoleKey.D4:
                case ConsoleKey.NumPad4:
                    RunDebuggingExample();
                    break;
                case ConsoleKey.D5:
                case ConsoleKey.NumPad5:
                    RunTestingExample();
                    break;
                case ConsoleKey.D6:
                case ConsoleKey.NumPad6:
                    RunObserveOnExample();
                    break;
                case ConsoleKey.D7:
                case ConsoleKey.NumPad7:
                    RunSubscribeAndObserveOnExample();
                    break;
                default:
                    Console.WriteLine("Exiting application.");
                    return;
            }

            Console.WriteLine("\nExample finished. Press any key to return to the menu.");
            Console.ReadKey();
        }
    }

    public static void RunCompositeDisposableExample()
    {
        Console.WriteLine("\n--- Running Subscription Management Example ---");
        Console.WriteLine("Demonstrates using CompositeDisposable to manage multiple subscriptions in a class.");

        var priceSource = new Subject<Price>();
        
        Console.WriteLine("\nCreating StockWidget and subscribing to price stream...");
        var widget = new StockWidget(priceSource);

        Console.WriteLine("Pushing price updates...");
        priceSource.OnNext(new Price { Value = 100, Stats = "Initial" });
        priceSource.OnNext(new Price { Value = 101, Stats = "Trending Up" });

        Console.WriteLine("\nDisposing StockWidget...");
        widget.Dispose();

        Console.WriteLine("\nPushing another price update (should not be received)...");
        priceSource.OnNext(new Price { Value = 99, Stats = "Ignored" });
        
        Console.WriteLine("\nWidget disposed. All its internal subscriptions are now cancelled.");
    }

    public static void RunTakeUntilExample()
    {
        Console.WriteLine("\n--- Running Lifetime Management with TakeUntil ---");
        Console.WriteLine("Demonstrates automatically unsubscribing when a signal stream fires.");

        // Поток-сигнал, который стрельнет, когда "окно закроется"
        var closeSignal = new Subject<Unit>();

        var stockStream = Observable.Interval(TimeSpan.FromMilliseconds(500))
            .Select(i => $"Price update #{i}");

        Console.WriteLine("\nSubscribing to stock stream. It will run until the 'close' signal is sent.");
        
        var subscription = stockStream
            .TakeUntil(closeSignal) // <--- ВОТ ОНО
            .Subscribe(
                price => Console.WriteLine(price),
                () => Console.WriteLine("Subscription automatically completed by TakeUntil.")
            );

        // Let the stream run for a couple of seconds
        Thread.Sleep(2200);

        Console.WriteLine("\n--- Sending close signal ---");
        closeSignal.OnNext(Unit.Default); // This triggers the TakeUntil

        // Wait a moment to show no more updates are coming
        Thread.Sleep(1000);

        Console.WriteLine("\nSubscription was automatically completed. Disposing it as a best practice.");
        subscription.Dispose(); // Good practice, though TakeUntil already completed it.
    }

    public static void RunTakeWhileExample()
    {
        Console.WriteLine("\n--- Running Auto-unsubscribe with TakeWhile ---");
        Console.WriteLine("Demonstrates automatically unsubscribing once a condition is no longer met.");

        var downloadStream = Observable.Interval(TimeSpan.FromMilliseconds(200))
            .Select(i => (int)(i * 10)) // Simulate progress: 0, 10, 20, ...
            .Publish()
            .RefCount();

        Console.WriteLine("\nStarting download. Stream will stop automatically when progress reaches 100.");

        var subscription = downloadStream
           .TakeWhile(progress => progress < 100)
           .Subscribe(
               p => Console.WriteLine($"Download progress: {p}%"),
               () => Console.WriteLine("Download Complete! TakeWhile automatically unsubscribed.") // Auto-dispose
           );
        
        // Let it run until it completes itself
        Thread.Sleep(2500);

        Console.WriteLine("\nSubscription was automatically completed. Disposing it as a best practice.");
        subscription.Dispose(); // Good practice, though TakeWhile already completed it.
    }

    public static void RunDebuggingExample()
    {
        Console.WriteLine("\n--- Running Debugging Example ---");
        Console.WriteLine("Rx stack traces can be unhelpful. Use 'Do' (or 'Tap') to inspect a stream at various points.");
        Console.WriteLine("Tip: Keep chains short and break them into separate, well-named methods.");

        var source = Observable.Range(1, 5);

        var finalStream = source
            .Do(x => Console.WriteLine($"[Do 1: Source] Emitted: {x}"))
            .Where(x => x % 2 != 0)
            .Do(x => Console.WriteLine($"[Do 2: After Where] Passed filter (is odd): {x}"))
            .Select(x => $"Item #{x}")
            .Do(
                x => Console.WriteLine($"[Do 3: After Select] Transformed to: '{x}'"),
                ex => Console.WriteLine($"[Do 3: Error] Exception: {ex.Message}"),
                () => Console.WriteLine("[Do 3: Completed] Chain finished.")
            );
            // You can also use .Do(x => Debugger.Break()) to set a conditional breakpoint.

        var subscription = finalStream.Subscribe(
            result => Console.WriteLine($"[Subscribe] Received: {result}"),
            () => Console.WriteLine("[Subscribe] Completed.")
        );

        subscription.Dispose();
    }

    public static void RunTestingExample()
    {
        Console.WriteLine("\n--- Running Unit Testing Example ---");
        Console.WriteLine("Use TestScheduler to test time-based operators instantly without real delays.");

        // 1. Создаем TestScheduler
        var scheduler = new TestScheduler();

        // 2. Создаем наблюдателя (для проверки результатов)
        var observer = scheduler.CreateObserver<string>();

        // 3. Создаем поток, используя TestScheduler
        var source = Observable.Interval(TimeSpan.FromSeconds(1), scheduler)
                               .Select(i => $"Tick {i}");

        // 4. Подписываемся
        var subscription = source.Subscribe(observer);

        // 5. "Путешествуем во времени"
        Console.WriteLine("Advancing time by 3.5 seconds...");
        scheduler.AdvanceBy(TimeSpan.FromSeconds(3.5).Ticks);

        // 6. Проверяем результаты
        Console.WriteLine("Checking results...");
        // Ожидаем 4 значения (на 0s, 1s, 2s, 3s)
        Console.WriteLine($"Expected 4 messages, got: {observer.Messages.Count}");
        for (int i = 0; i < observer.Messages.Count; i++)
        {
            Console.WriteLine($"  - Message {i+1}: '{observer.Messages[i].Value.Value}' at time {TimeSpan.FromTicks(observer.Messages[i].Time).TotalSeconds}s");
        }

        // 7. Отписываемся и проверяем, что больше ничего не приходит
        Console.WriteLine("\nDisposing subscription and advancing time again...");
        subscription.Dispose();
        scheduler.AdvanceBy(TimeSpan.FromSeconds(10).Ticks);
        
        Console.WriteLine($"Expected 4 messages after dispose, got: {observer.Messages.Count}");
        Console.WriteLine("\nTest finished. Time-based logic was tested in milliseconds.");
    }

    public static void RunObserveOnExample()
    {
        Console.WriteLine("\n--- Running ObserveOn Example ---");
        Console.WriteLine("ObserveOn changes the execution context (thread) for operators DOWNSTREAM from it.");
        Console.WriteLine($"Main thread is: {Thread.CurrentThread.ManagedThreadId}");

        var subscription = Observable.Interval(TimeSpan.FromSeconds(1))
            .Do(x => Console.WriteLine($"[Upstream] Interval is producing value '{x}' on thread {Thread.CurrentThread.ManagedThreadId}"))
            .ObserveOn(NewThreadScheduler.Default) // Switch to a new thread for the rest of the chain
            .Do(x => Console.WriteLine($"[Downstream] After ObserveOn, processing '{x}' on thread {Thread.CurrentThread.ManagedThreadId}"))
            .Subscribe(
                x => Console.WriteLine($"[Subscribe] Received final value '{x}' on thread {Thread.CurrentThread.ManagedThreadId}")
            );

        Thread.Sleep(2500);
        subscription.Dispose();
    }

    public static void RunSubscribeAndObserveOnExample()
    {
        Console.WriteLine("\n--- Running SubscribeOn and ObserveOn Example ---");
        Console.WriteLine("SubscribeOn affects the UPSTREAM operators (where the work starts).");
        Console.WriteLine("ObserveOn affects the DOWNSTREAM operators (where the results are handled).");
        Console.WriteLine($"Main thread is: {Thread.CurrentThread.ManagedThreadId}");

        var coldObservable = Observable.Create<string>(o =>
        {
            Console.WriteLine($"[Observable.Create] Subscription logic is running on thread {Thread.CurrentThread.ManagedThreadId}. This is controlled by SubscribeOn.");
            o.OnNext("Hello");
            o.OnCompleted();
            return Disposable.Empty;
        });

        var subscription = coldObservable
            .Do(x => Console.WriteLine($"[Upstream] Processing '{x}' on thread {Thread.CurrentThread.ManagedThreadId}. Still on the SubscribeOn thread."))
            .SubscribeOn(NewThreadScheduler.Default) // Dictates the thread for the Observable.Create block and upstream operators.
            .ObserveOn(ThreadPoolScheduler.Instance) // Switches the thread for all downstream operators.
            .Do(x => Console.WriteLine($"[Downstream] Processing '{x}' on thread {Thread.CurrentThread.ManagedThreadId}. Now on the ObserveOn thread."))
            .Subscribe(
                x => Console.WriteLine($"[Subscribe] Received final value '{x}' on thread {Thread.CurrentThread.ManagedThreadId}")
            );

        Thread.Sleep(500);
        subscription.Dispose();
    }
}
