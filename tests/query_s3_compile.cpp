// Instantiate every native Query operation without opening a connection.
#include <servicelib/dataquery/s3/operations.hpp>

namespace {
template <typename Request>
struct Handler {
  boost::asio::awaitable<Request> buildRequest(servicelib::MessageContext, auto&, int&, const int&) {
    co_return Request{};
  }
  boost::asio::awaitable<void> handleResult(servicelib::MessageContext ctx, auto& sc, int&, const auto&) {
    co_await sc.collect(ctx, 1);
  }
  boost::asio::awaitable<void> handlePage(servicelib::MessageContext ctx, auto& sc, int&, const Aws::S3::Model::ListObjectsV2Result&) {
    co_await sc.collect(ctx, 1);
  }
};
}  // namespace

boost::asio::awaitable<void> queryS3Operations(std::shared_ptr<Aws::S3::S3Client> client,
    servicelib::MessageContext ctx, servicelib::dataquery::StreamContext<int, int>& sc) {
  namespace s3 = servicelib::dataquery::s3;
  int state{};
  const auto timeout = std::chrono::milliseconds(1000);
  Handler<Aws::S3::Model::GetObjectRequest> get;
  Handler<Aws::S3::Model::HeadObjectRequest> head;
  Handler<Aws::S3::Model::PutObjectRequest> put;
  Handler<Aws::S3::Model::DeleteObjectRequest> remove;
  Handler<Aws::S3::Model::ListObjectsV2Request> list;
  co_await s3::GetObject(client, timeout).execute(ctx, sc, state, 1, get);
  co_await s3::HeadObject(client, timeout).execute(ctx, sc, state, 1, head);
  co_await s3::PutObject(client, timeout).execute(ctx, sc, state, 1, put);
  co_await s3::DeleteObject(client, timeout).execute(ctx, sc, state, 1, remove);
  co_await s3::ListObjects(client, timeout).execute(ctx, sc, state, 1, list);
}
