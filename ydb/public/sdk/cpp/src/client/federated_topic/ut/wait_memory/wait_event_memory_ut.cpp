#include <ydb/public/sdk/cpp/src/client/federated_topic/impl/federated_read_session.h>

#include <library/cpp/malloc/api/malloc.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <util/string/builder.h>

#include <memory>
#include <optional>
#include <vector>

namespace NYdb::inline Dev::NFederatedTopic {

    std::shared_ptr<IFederatedReadSession> MakeFederatedReadSessionForTest(std::vector<std::shared_ptr<NTopic::IReadSession>> subsessions);

    namespace {

        class TSubSession final: public NTopic::IReadSession {
        public:
            explicit TSubSession(bool ready)
                : Ready(ready)
            {
            }

            NThreading::TFuture<void> WaitEvent() override {
                if (Ready) {
                    return NThreading::MakeFuture();
                }
                return Pending.GetFuture();
            }

            std::vector<NTopic::TReadSessionEvent::TEvent> GetEvents(bool, std::optional<size_t>, size_t) override {
                return {};
            }

            std::vector<NTopic::TReadSessionEvent::TEvent> GetEvents(const NTopic::TReadSessionGetEventSettings&) override {
                return {};
            }

            std::optional<NTopic::TReadSessionEvent::TEvent> GetEvent(bool, size_t) override {
                return std::nullopt;
            }

            std::optional<NTopic::TReadSessionEvent::TEvent> GetEvent(const NTopic::TReadSessionGetEventSettings&) override {
                return std::nullopt;
            }

            bool Close(TDuration) override {
                return true;
            }

            NTopic::TReaderCounters::TPtr GetCounters() const override {
                return MakeIntrusive<NTopic::TReaderCounters>();
            }

            std::string GetSessionId() const override {
                return Ready ? "active" : "idle";
            }

        private:
            bool Ready;
            NThreading::TPromise<void> Pending = NThreading::NewPromise<void>();
        };

        size_t AllocatedBytes() {
            return reinterpret_cast<size_t>(NMalloc::MallocInfo().GetParam("allocated"));
        }

    } // namespace

    Y_UNIT_TEST_SUITE(TFederatedReadSessionWaitMemory) {

        Y_UNIT_TEST(IdleDatabaseDoesNotAccumulateWaitCallbacks) {
            const auto mallocInfo = NMalloc::MallocInfo();
            UNIT_ASSERT_C(TStringBuf(mallocInfo.Name) == "jemalloc", mallocInfo.Name);

            std::vector<std::shared_ptr<NTopic::IReadSession>> subsessions;
            subsessions.push_back(std::make_shared<TSubSession>(false));
            subsessions.push_back(std::make_shared<TSubSession>(true));
            auto session = MakeFederatedReadSessionForTest(std::move(subsessions));

            const size_t allocatedBefore = AllocatedBytes();
            for (int iteration = 0; iteration < 100'000; ++iteration) {
                UNIT_ASSERT_C(session->WaitEvent().Wait(TDuration::Zero()), iteration);
            }
            const size_t allocatedAfter = AllocatedBytes();
            UNIT_ASSERT_C(allocatedAfter <= allocatedBefore + static_cast<size_t>(1_MB), TStringBuilder() << "allocated before=" << allocatedBefore << " after=" << allocatedAfter);
        }

    } // Y_UNIT_TEST_SUITE(TFederatedReadSessionWaitMemory)

} // namespace NYdb::inline Dev::NFederatedTopic
