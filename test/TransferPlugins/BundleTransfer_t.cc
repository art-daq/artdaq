#define BOOST_TEST_MODULE BundleTransfer_t

#include "artdaq/DAQdata/Globals.hh"
#include "artdaq/TransferPlugins/MakeTransferPlugin.hh"
#include "artdaq-core/Utilities/configureMessageFacility.hh"
#include "cetlib/quiet_unit_test.hpp"

#include <fhiclcpp/ParameterSet.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <memory>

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
		BOOST_REQUIRE_EQUAL(bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
		BOOST_REQUIRE_EQUAL(listen(listen_fd_, 1), 0);
		socklen_t len = sizeof(addr);
		BOOST_REQUIRE_EQUAL(getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len), 0);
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
}  // namespace

BOOST_AUTO_TEST_SUITE(BundleTransfer_test)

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
