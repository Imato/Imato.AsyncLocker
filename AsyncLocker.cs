using System.Collections.Concurrent;

namespace Imato.AsyncLocker;

public static class AsyncKeyLocker
{
	private static ConcurrentDictionary<object, AsyncLock> _executedScripts = new();

	/// <summary>
	/// Try lock key or wait
	/// </summary>
	/// <param name="key"></param>
	/// <param name="ct"></param>
	/// <returns></returns>
	public static async Task<AsyncLock> LockAsync(object key, CancellationToken ct = default)
	{
		var semaphore = _executedScripts.GetOrAdd(key, new AsyncLock());
		await semaphore.WaitAsync(ct);
		return semaphore;
	}

	/// <summary>
	///  Try lock key or wait
	/// </summary>
	/// <param name="key"></param>
	/// <returns></returns>
	public static AsyncLock Lock(object key)
	{
		var semaphore = _executedScripts.GetOrAdd(key, new AsyncLock());
		semaphore.Wait();
		return semaphore;
	}

	/// <summary>
	/// Try lock key or wait. Return Accrued = false if it accrued in tother threads
	/// </summary>
	/// <param name="key"></param>
	/// <param name="ct"></param>
	/// <returns></returns>

	public static async Task<(bool Accrued, AsyncLock Lock)> LockOnceAsync(string key, CancellationToken ct = default)
	{
		var semapthore = new AsyncLock();
		var result = _executedScripts.TryAdd(key, semapthore);
		if (result)
		{
			return (true, semapthore);
		}

		semapthore = _executedScripts.GetOrAdd(key, semapthore);
		await semapthore.WaitAsync(ct);
		return (false, semapthore);
	}

	/// <summary>
	/// Try lock key or wait. Return Accrued = false if it accrued in tother threads
	/// </summary>
	/// <param name="key"></param>
	/// <returns></returns>
	public static (bool Accrued, AsyncLock Lock) LockOnce(string key)
	{
		var semapthore = new AsyncLock();
		var accrued = _executedScripts.TryAdd(key, semapthore);
		semapthore = _executedScripts.GetOrAdd(key, semapthore);
		semapthore.Wait();
		return (accrued, semapthore);
	}
}

public class AsyncLock : IDisposable, IAsyncDisposable
{
	private SemaphoreSlim? _semaphore = new SemaphoreSlim(1, 1);

	public Task WaitAsync(CancellationToken ct = default) => _semaphore?.WaitAsync(ct) ?? Task.CompletedTask;

	public void Wait() => _semaphore?.Wait();

	public void Dispose()
	{
		try
		{
			_semaphore?.Release();
		}
		catch { }
	}

	public ValueTask DisposeAsync()
	{
		Dispose();
		return ValueTask.CompletedTask;
	}
}