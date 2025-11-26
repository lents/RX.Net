using System;
using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Threading;
using System.Threading.Tasks;

public class SearchHandler : IDisposable
{
    // "Сервис" для поиска, такой же, как в предыдущем примере
    private class SearchService
    {
        public async Task<string[]> SearchAsync(string text, CancellationToken token)
        {
            Console.WriteLine($"[Service] Начало поиска для: '{text}'");
            // Имитация длительной операции
            await Task.Delay(1000, token);
            Console.WriteLine($"[Service] Завершение поиска для: '{text}'");
            return new[] { $"Результат 1 для '{text}'", $"Результат 2 для '{text}'" };
        }
    }

    private readonly SearchService _searchService = new();
    private readonly ISubject<string> _textChangedSubject = new Subject<string>();
    private IDisposable? _subscription;

    public SearchHandler()
    {
        _subscription = _textChangedSubject
            // 1. Задержка (Debounce/Throttle): ждем 300 мс после последнего ввода
            .Throttle(TimeSpan.FromMilliseconds(300))
            // 2. Отбираем только уникальные последовательные значения
            .DistinctUntilChanged()
            // 3. Проецируем каждое значение в "Observable" результата поиска
            //    Observable.FromAsync позволяет обернуть Task-based метод
            .Select(term => Observable.FromAsync(token => _searchService.SearchAsync(term, token)))
            // 4. !Магия: Переключаемся на самый новый Observable, отменяя предыдущий
            .Switch()
            // 5. Подписываемся на получение результатов
            .Subscribe(
                results => UpdateUi(results), // Обработчик успешного результата
                ex => ShowError(ex)            // Обработчик ошибки
            );
    }

    // Метод для "симуляции" изменения текста
    public void OnTextChanged(string text)
    {
        Console.WriteLine($"\n-> Ввод: '{text}'");
        _textChangedSubject.OnNext(text);
    }

    private void UpdateUi(string[] results)
    {
        Console.WriteLine("[UI] ===== Результаты поиска =====");
        foreach (var result in results)
        {
            Console.WriteLine($"[UI] {result}");
        }
        Console.WriteLine("[UI] =============================");
    }

    private void ShowError(Exception ex)
    {
        // TaskCanceledException является ожидаемой, когда Switch() отменяет предыдущий запрос
        if (ex is TaskCanceledException)
        {
            Console.WriteLine("[Rx] Предыдущий поиск был отменен. Это нормально.");
            return;
        }
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[Error] Произошла ошибка: {ex.Message}");
        Console.ResetColor();
    }

    // Освобождаем подписку при завершении работы
    public void Dispose()
    {
        _subscription?.Dispose();
    }
}

public class Program
{    
    public static async Task Main(string[] args)
    {
        using var searchHandler = new SearchHandler();

        Console.WriteLine("Программа имитирует быстрый ввод текста для поиска с помощью Rx.NET.");
        Console.WriteLine("Введите текст и нажмите Enter. Для выхода введите 'exit'.");

        // Имитация быстрого ввода
        var simulatedInput = new[] { "a", "ap", "app", "appl", "apple" };
        foreach (var text in simulatedInput)
        {
            searchHandler.OnTextChanged(text);
            await Task.Delay(150); // Пауза между "нажатиями"
        }

        // Даем время последнему запросу завершиться
        await Task.Delay(2000);

        Console.WriteLine("\nТеперь вы можете вводить текст вручную.");

        while (true)
        {
            var line = Console.ReadLine();
            if (line?.ToLower() == "exit")
            {
                break;
            }
            if (!string.IsNullOrEmpty(line))
            {
                searchHandler.OnTextChanged(line);
            }
        }
    }
}

