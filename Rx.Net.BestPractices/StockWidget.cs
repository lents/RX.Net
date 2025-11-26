using System.Reactive.Disposables;
using System.Reactive.Linq;

public class StockWidget : IDisposable
{
    // Мешок для мусора
    private readonly CompositeDisposable _disposables = new();

    public StockWidget(IObservable<Price> prices)
    {
        Console.WriteLine("StockWidget: Subscribing to UI and Stats updates.");
        prices
            .Subscribe(p => UpdateUi(p))
            .AddTo(_disposables); // Extension method (Best Practice)
                                  // Или классически: _disposables.Add(...);

        prices
            .Select(p => p.Stats)
            .Subscribe(s => UpdateStats(s))
            .AddTo(_disposables);
    }

    private void UpdateUi(Price p) => Console.WriteLine($"[UI] Price updated: {p.Value}");
    private void UpdateStats(string s) => Console.WriteLine($"[Stats] Stats updated: {s}");

    public void Dispose()
    {
        // Выносим мусор одним махом
        Console.WriteLine("StockWidget: Disposing all subscriptions.");
        _disposables.Dispose();
        // Все подписки разом отменяются
    }
}
