// Демонстрация проблем ручного управления асинхронными операциями
public class SearchHandler
{
    // "Сервис" для поиска
    private class SearchService
    {
        public async Task<string[]> SearchAsync(string text, CancellationToken token)
        {
            Console.WriteLine($"[Service] Начало поиска для: '{text}'");
            // Имитация длительной операции (например, сетевого запроса)
            await Task.Delay(1000, token);
            Console.WriteLine($"[Service] Завершение поиска для: '{text}'");
            return new[] { $"Результат 1 для '{text}'", $"Результат 2 для '{text}'" };
        }
    }

    private readonly SearchService _searchService = new();
    private CancellationTokenSource? _cts;
    private string _lastSearchText = string.Empty;
    private readonly object _syncRoot = new();

    // Метод, который вызывается при "изменении текста"
    public async Task OnTextChanged(string text)
    {
        Console.WriteLine($"\n-> Ввод: '{text}'");

        // 1. Ручное управление состоянием отмены: отменяем предыдущий запущенный поиск
        if (_cts != null)
        {
            Console.WriteLine("[Cancel] Отмена предыдущего запроса...");
            _cts.Cancel();
            _cts.Dispose(); // Освобождаем ресурсы
        }

        _cts = new CancellationTokenSource();
        var token = _cts.Token;

        try
        {
            // 2. "Костыль" для Throttle/Debounce (задержка ввода)
            // Ждем 300 мс, прежде чем начать поиск. Если придет новый ввод, эта задача будет отменена.
            await Task.Delay(300, token);

            // 3. Race Condition Check: проверка, не изменился ли текст за время задержки
            lock (_syncRoot)
            {
                // Если текст тот же, что и у последнего *успешно запущенного* поиска, выходим.
                // Это предотвращает запуск дублирующих запросов.
                if (text == _lastSearchText)
                {
                    Console.WriteLine($"[Sync] Текст '{text}' не изменился. Поиск не требуется.");
                    return;
                }
                _lastSearchText = text;
                Console.WriteLine($"[Sync] Обновлен последний текст для поиска: '{_lastSearchText}'");
            }

            // 4. Сам запрос
            var results = await _searchService.SearchAsync(text, token);

            // 5. Обновление UI (еще одна проверка на отмену)
            if (!token.IsCancellationRequested)
            {
                UpdateUi(results);
            }
            else
            {
                Console.WriteLine($"[UI] Результаты для '{text}' не будут отображены, так как запрос был отменен.");
            }
        }
        catch (TaskCanceledException)
        {
            // Игнорируем отмену - это ожидаемое поведение
            Console.WriteLine($"[Catch] Задача для текста '{text}' была отменена, как и ожидалось.");
        }
        catch (Exception ex)
        {
            ShowError(ex);
        }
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
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[Error] Произошла ошибка: {ex.Message}");
        Console.ResetColor();
    }
}

public class Program
{
    public static async Task Main(string[] args)
    {
        var searchHandler = new SearchHandler();

        Console.WriteLine("Программа имитирует быстрый ввод текста для поиска.");
        Console.WriteLine("Введите текст и нажмите Enter. Для выхода введите 'exit'.");

        // Имитация быстрого ввода нескольких поисковых запросов
        var simulatedInput = new[] { "a", "ap", "app", "appl", "apple" };
        foreach (var text in simulatedInput)
        {
            // Запускаем обработку, не дожидаясь ее завершения
            _ = searchHandler.OnTextChanged(text);
            await Task.Delay(150); // Короткая пауза между "нажатиями клавиш"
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
                await searchHandler.OnTextChanged(line);
            }
        }
    }
}