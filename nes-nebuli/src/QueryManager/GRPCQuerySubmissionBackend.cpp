/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#include <QueryManager/GRPCQuerySubmissionBackend.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>

#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Runtime/Execution/QueryStatus.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Util/Logger/Logger.hpp>
#include <WorkerStatus.hpp>

#include <google/protobuf/empty.pb.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/status.h>
#include <magic_enum/magic_enum.hpp>

#include <ErrorHandling.hpp>
#include <SingleNodeWorkerRPCService.grpc.pb.h>
#include <SingleNodeWorkerRPCService.pb.h>

#include <QueryManager/FileQueryPlanStore.h>

namespace NES
{

GRPCQuerySubmissionBackend::GRPCQuerySubmissionBackend(WorkerConfig config)
    : stub{WorkerRPCService::NewStub(
          grpc::CreateChannel(
              config.grpc.getRawValue(),
              grpc::InsecureChannelCredentials()))}
    , planStore{std::make_unique<FileQueryPlanStore>(
          "/tmp/nes-worker-store/" + config.grpc.getRawValue() )} // Janhvi
    , workerConfig{std::move(config)}
{
}

std::expected<LocalQueryId, Exception>
GRPCQuerySubmissionBackend::registerQuery(LogicalPlan localPlan)
{
    grpc::ClientContext context;
    RegisterQueryRequest request;
    RegisterQueryReply reply;

    request.mutable_queryplan()->CopyFrom(
        QueryPlanSerializationUtil::serializeQueryPlan(localPlan));

    const auto status = stub->RegisterQuery(&context, request, &reply);
    if (!status.ok())
    {
        return std::unexpected{QueryRegistrationFailed(
            "Status: {}\nMessage: {}\nDetail: {}",
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }

    // Persist logical plan AFTER successful registration
    const auto localId = LocalQueryId{reply.queryid()};
    planStore->persist(localId, localPlan);

    NES_DEBUG("Registration to node {} was successful.", workerConfig.grpc);
    return localId;

}

std::expected<void, Exception>
GRPCQuerySubmissionBackend::start(LocalQueryId queryId)
{
    grpc::ClientContext context;
    StartQueryRequest request;
    google::protobuf::Empty response;

    request.set_queryid(queryId.getRawValue());

    const auto status = stub->StartQuery(&context, request, &response);
    if (status.ok())
    {
        NES_DEBUG("Starting query {} on node {} was successful.",
                  queryId,
                  workerConfig.grpc);
        return {};
    }

    return std::unexpected{QueryStartFailed(
        "Status: {}\nMessage: {}\nDetail: {}",
        magic_enum::enum_name(status.error_code()),
        status.error_message(),
        status.error_details())};
}

std::expected<LocalQueryStatus, Exception>
GRPCQuerySubmissionBackend::status(LocalQueryId queryId) const
{
    grpc::ClientContext context;
    QueryStatusRequest request;
    QueryStatusReply response;

    request.set_queryid(queryId.getRawValue());

    const auto status =
        stub->RequestQueryStatus(&context, request, &response);

    if (!status.ok())
    {
        if (status.error_code() == grpc::StatusCode::NOT_FOUND)
        {
            return std::unexpected{QueryNotFound("{}", queryId)};
        }

        return std::unexpected{QueryStatusFailed(
            "Could not request status for query {}.\n"
            "Status: {}\nMessage: {}\nDetail: {}",
            queryId,
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }

    QueryMetrics metrics;
    metrics.start = std::chrono::system_clock::time_point{
        std::chrono::milliseconds(response.metrics().startunixtimeinms())};
    metrics.running = std::chrono::system_clock::time_point{
        std::chrono::milliseconds(response.metrics().runningunixtimeinms())};
    metrics.stop = std::chrono::system_clock::time_point{
        std::chrono::milliseconds(response.metrics().stopunixtimeinms())};

    if (response.metrics().has_error())
    {
        const auto& err = response.metrics().error();
        metrics.error = Exception(err.message(), err.code());
    }

    auto state = magic_enum::enum_cast<QueryState>(
        static_cast<uint8_t>(response.state()));
    if (!state)
    {
        return std::unexpected{QueryStatusFailed(
            "Unknown query state `{}` for query {}",
            magic_enum::enum_name(response.state()),
            queryId)};
    }

    return LocalQueryStatus(
        LocalQueryId{response.queryid()},
        *state,
        metrics);
}

std::expected<WorkerStatus, Exception>
GRPCQuerySubmissionBackend::workerStatus(
    std::chrono::system_clock::time_point after) const
{
    grpc::ClientContext context;
    WorkerStatusRequest request;
    WorkerStatusResponse response;

    request.set_after_unix_timestamp_in_milli_seconds(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            after.time_since_epoch()).count());

    const auto status =
        stub->RequestStatus(&context, request, &response);

    if (!status.ok())
    {
        return std::unexpected{
            UnknownException("GRPC Status: {}", status.error_message())};
    }

    return deserializeWorkerStatus(&response);
}

std::expected<void, Exception>
GRPCQuerySubmissionBackend::stop(LocalQueryId queryId)
{
    grpc::ClientContext context;
    StopQueryRequest request;
    google::protobuf::Empty response;

    request.set_queryid(queryId.getRawValue());
    request.set_terminationtype(StopQueryRequest::Graceful);

    const auto status = stub->StopQuery(&context, request, &response);
    if (status.ok())
    {
        NES_DEBUG("Stopping query {} on node {} was successful.",
                  queryId,
                  workerConfig.grpc);
        return {};
    }

    return std::unexpected{QueryStopFailed(
        "Status: {}\nMessage: {}\nDetail: {}",
        magic_enum::enum_name(status.error_code()),
        status.error_message(),
        status.error_details())};
}

std::expected<void, Exception>
GRPCQuerySubmissionBackend::unregister(LocalQueryId queryId)
{
    grpc::ClientContext context;
    UnregisterQueryRequest request;
    google::protobuf::Empty response;

    request.set_queryid(queryId.getRawValue());

    const auto status =
        stub->UnregisterQuery(&context, request, &response);

    if (!status.ok())
    {
        return std::unexpected{QueryUnregistrationFailed(
            "Status: {}\nMessage: {}\nDetail: {}",
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }

    planStore->erase(queryId);

    NES_DEBUG("Unregister of query {} on node {} was successful.",
              queryId,
              workerConfig.grpc);
    return {};


}


BackendProvider createGRPCBackend()
{
    return [](const WorkerConfig& config)
    {
        return std::make_unique<GRPCQuerySubmissionBackend>(config);
    };
}

} // namespace NES
