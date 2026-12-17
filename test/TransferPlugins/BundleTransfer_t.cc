#define BOOST_TEST_MODULE BundleTransfer_t

#include "artdaq-core/Utilities/configureMessageFacility.hh"
#include "artdaq/DAQdata/Globals.hh"
#include "artdaq/TransferPlugins/MakeTransferPlugin.hh"
#include "cetlib/quiet_unit_test.hpp"

#include <fhiclcpp/ParameterSet.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <future>
#include <memory>
#include <numeric>
#include <utility>
#include <vector>

namespace {
/// A receiver which accepts a connection, but never reads from it
class StalledReceiver
{
public:
	StalledReceiver()
	{
		listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
		int rcvbuf = 4096;
		setsockopt(listen_fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));
		sockaddr_in addr{};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = 0;
		BOOST_REQUIRE_EQUAL(bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);  // NOLINT
		BOOST_REQUIRE_EQUAL(listen(listen_fd_, 1), 0);
		socklen_t len = sizeof(addr);
		BOOST_REQUIRE_EQUAL(getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len), 0);  // NOLINT
		port_ = ntohs(addr.sin_port);
	}
	~StalledReceiver()
	{
		if (accepted_fd_ != -1) close(accepted_fd_);
		close(listen_fd_);
	}

	int port() const { return port_; }
	void accept_connection() { accepted_fd_ = accept(listen_fd_, nullptr, nullptr); }

private:
	int listen_fd_{-1};
	int accepted_fd_{-1};
	int port_{0};
};

void check_transfer(bool reliable)
{
	artdaq::configureMessageFacility("BundleTransfer_t", true, true);

	int port = 0;
	{
		StalledReceiver reservation;
		port = reservation.port();
	}

	fhicl::ParameterSet host_ps;
	host_ps.put("rank", 1);
	host_ps.put("host", "localhost");

	fhicl::ParameterSet pset;
	pset.put("transferPluginType", "Bundle");
	pset.put("source_rank", 0);
	pset.put("destination_rank", 1);
	pset.put("port", port);
	pset.put("send_retry_timeout_us", 100000);
	pset.put("send_threshold_bytes", 1024);
	pset.put("max_hold_time_us", 10000);
	pset.put("host_map", std::vector<fhicl::ParameterSet>{host_ps});

	fhicl::ParameterSet container_pset;
	container_pset.put("bundle", pset);
	auto receiver = artdaq::MakeTransferPlugin(container_pset, "bundle", artdaq::TransferInterface::Role::kReceive);
	auto sender = artdaq::MakeTransferPlugin(container_pset, "bundle", artdaq::TransferInterface::Role::kSend);

	std::vector<artdaq::Fragment> expected;
	for (artdaq::Fragment::sequence_id_t seq = 1; seq <= 8; ++seq)
	{
		artdaq::Fragment fragment(seq, 42, artdaq::Fragment::FirstUserFragmentType, 1000 + seq);
		fragment.resize(seq * 4);
		std::iota(fragment.dataBegin(), fragment.dataEnd(), seq * 100);
		expected.emplace_back(std::move(fragment));
	}

	auto receiving = std::async(std::launch::async, [&] {
		std::vector<std::pair<int, artdaq::Fragment>> received;
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (received.size() < expected.size() && std::chrono::steady_clock::now() < deadline)
		{
			artdaq::Fragment fragment;
			auto rank = receiver->receiveFragment(fragment, 100000);
			if (rank != artdaq::TransferInterface::RECV_TIMEOUT)
			{
				received.emplace_back(rank, std::move(fragment));
				if (rank < 0) break;
			}
		}
		return received;
	});
	auto sending = std::async(std::launch::async, [&] {
		std::vector<artdaq::TransferInterface::CopyStatus> statuses;
		for (auto const& fragment : expected)
		{
			if (reliable)
			{
				auto copy = fragment;
				statuses.push_back(sender->transfer_fragment_reliable_mode(std::move(copy)));
			}
			else
			{
				statuses.push_back(sender->transfer_fragment_min_blocking_mode(fragment, 100000));
			}
		}
		return statuses;
	});

	auto statuses = sending.get();
	auto received = receiving.get();
	for (auto status : statuses)
	{
		BOOST_CHECK_EQUAL(artdaq::TransferInterface::CopyStatusToString(status), "Success");
	}
	BOOST_REQUIRE_EQUAL(received.size(), expected.size());
	for (size_t ii = 0; ii < expected.size(); ++ii)
	{
		auto const& fragment = received[ii].second;
		BOOST_CHECK_EQUAL(received[ii].first, 0);
		BOOST_CHECK_EQUAL(fragment.sequenceID(), expected[ii].sequenceID());
		BOOST_CHECK_EQUAL(fragment.fragmentID(), expected[ii].fragmentID());
		BOOST_CHECK_EQUAL(fragment.type(), expected[ii].type());
		BOOST_CHECK_EQUAL(fragment.timestamp(), expected[ii].timestamp());
		BOOST_REQUIRE_EQUAL(fragment.dataSize(), expected[ii].dataSize());
		BOOST_CHECK_EQUAL_COLLECTIONS(fragment.dataBegin(), fragment.dataEnd(),
		                              expected[ii].dataBegin(), expected[ii].dataEnd());
	}
}
// NOLINTNEXTLINE
}  // namespace

BOOST_AUTO_TEST_SUITE(BundleTransfer_test)

BOOST_AUTO_TEST_CASE(ReliableTransfer)
{
	check_transfer(true);
}

BOOST_AUTO_TEST_CASE(MinBlockingTransfer)
{
	check_transfer(false);
}

// Before the fix, destroying a BundleTransfer whose receiver had stopped reading blocked forever,
// because the send thread was stuck in the middle of a partially sent message.
BOOST_AUTO_TEST_CASE(DestructorDoesNotHangWhenReceiverStopsReading)
{
	artdaq::configureMessageFacility("BundleTransfer_t", true, true);

	StalledReceiver receiver;

	fhicl::ParameterSet host_ps;
	host_ps.put("rank", 1);
	host_ps.put("host", "localhost");

	fhicl::ParameterSet pset;
	pset.put("transferPluginType", "Bundle");
	pset.put("source_rank", 0);
	pset.put("destination_rank", 1);
	pset.put("buffer_count", 2);
	pset.put("max_fragment_size_words", 0x40000);
	pset.put("tcp_send_buffer_size", 4096);
	pset.put("port", receiver.port());
	pset.put("send_threshold_bytes", 1);
	pset.put("max_hold_time_us", 1000);
	pset.put("host_map", std::vector<fhicl::ParameterSet>{host_ps});

	fhicl::ParameterSet container_pset;
	container_pset.put("bundle", pset);

	auto transfer = artdaq::MakeTransferPlugin(container_pset, "bundle", artdaq::TransferInterface::Role::kSend);
	receiver.accept_connection();

	// Larger than the socket buffers, so the send can never complete
	for (artdaq::Fragment::sequence_id_t seq = 1; seq <= 2; ++seq)
	{
		artdaq::Fragment frag(seq, 1, seq);
		frag.resize(0x20000);
		transfer->transfer_fragment_min_blocking_mode(frag, 100000);
	}
	// Let the send thread start sending, and block on the receiver
	usleep(500000);

	auto start = std::chrono::steady_clock::now();
	transfer.reset();
	auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	// The destructor waits 10 s for the send thread, then interrupts it
	BOOST_CHECK_LT(elapsed, 30.0);
}

BOOST_AUTO_TEST_SUITE_END()
