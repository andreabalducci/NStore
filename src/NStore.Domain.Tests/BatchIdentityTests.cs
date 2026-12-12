using System.Threading.Tasks;
using Xunit;

namespace NStore.Domain.Tests
{
    public class BatchIdentityTests : BaseBatchRepositoryTest
    {
        [Fact]
        public async Task SaveManyAsync_rejects_another_instance_of_an_already_tracked_aggregate()
        {
            var ids = new[] { "Counter_1" };
            async Task<CounterAggregate> Load(IBatchRepository repo) =>
                (await repo.GetManyByIdAsync<CounterAggregate>(ids))[ids[0]];
            var a = CreateBatchRepository();
            var first = await Load(a);
            first.Increment();
            Assert.True((await a.SaveManyAsync(new[] { first }, "op1")).Success);
            var b = CreateBatchRepository();
            var second = await Load(b);
            Assert.NotSame(first, second);
            Assert.Equal(1L, second.Version);
            second.Increment();
            await Assert.ThrowsAsync<RepositoryMismatchException>(
                () => a.SaveManyAsync(new[] { second }, "op2"));
            Assert.Equal(1L, (await Load(CreateBatchRepository())).Version);
            Assert.Same(first, await Load(a));
        }
    }
}
