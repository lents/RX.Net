using System.Reactive.Disposables;

public static class DisposableExtensions
{
    public static IDisposable AddTo(this IDisposable disposable, CompositeDisposable composite)
    {
        composite.Add(disposable);
        return disposable;
    }
}
