#define TRACE_NAME "SharedMemoryEventManager_t"

#include "artdaq-core/Core/SharedMemoryEventReceiver.hh"
#include "artdaq-core/Data/Fragment.hh"
#include "artdaq/DAQrate/SharedMemoryEventManager.hh"

#define BOOST_TEST_MODULE SharedMemoryEventManager_t
#include "cetlib/quiet_unit_test.hpp"
#include "cetlib_except/exception.h"

#include <atomic>
#include <thread>
#include <vector>

BOOST_AUTO_TEST_SUITE(SharedMemoryEventManager_test)

artdaq::detail::RawFragmentHeader GetHeader(artdaq::FragmentPtr const& frag)
{
	return *reinterpret_cast<artdaq::detail::RawFragmentHeader*>(frag->headerAddress());  // NOLINT(runtime/casting,cppcoreguidelines-pro-type-reinterpret-cast)
}

BOOST_AUTO_TEST_CASE(Construct)
{
	TLOG(TLVL_INFO) << "Test Construct BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 2);
	artdaq::SharedMemoryEventManager t(pset, pset);

	BOOST_REQUIRE_EQUAL(t.runID(), 0);
	BOOST_REQUIRE_EQUAL(t.GetSubrunForSequenceID(1), 1);
	BOOST_REQUIRE_EQUAL(t.GetLockedBufferCount(), 0);
	t.startRun(1);
	BOOST_REQUIRE_EQUAL(t.runID(), 1);
	BOOST_REQUIRE_EQUAL(t.GetSubrunForSequenceID(1), 1);
	TLOG(TLVL_INFO) << "Test Construct END";
}

BOOST_AUTO_TEST_CASE(AddFragment)
{
	TLOG(TLVL_INFO) << "Test AddFragment BEGIN";

	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 2);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;
	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	bool sts = t.AddFragment(std::move(frag), 1000000, tmpFrag);
	BOOST_REQUIRE_EQUAL(sts, true);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 1);
	TLOG(TLVL_INFO) << "Test AddFragment END";
}

BOOST_AUTO_TEST_CASE(DataFlow)
{
	TLOG(TLVL_INFO) << "Test DataFlow BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 3);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;

	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	auto hdr = GetHeader(frag);
	auto fragLoc = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 1);

	frag->setFragmentID(1);
	hdr = GetHeader(frag);
	auto fragLoc2 = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 2);
	BOOST_REQUIRE_EQUAL(fragLoc + frag->size(), fragLoc2);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

	frag->setFragmentID(2);
	hdr = GetHeader(frag);
	auto fragLoc3 = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc3, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(fragLoc2 + frag->size(), fragLoc3);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

	TLOG(TLVL_INFO) << "Test DataFlow END";
}

BOOST_AUTO_TEST_CASE(EndOfData)
{
	TLOG(TLVL_INFO) << "Test EndOfData BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 1);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;

	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	auto hdr = GetHeader(frag);
	auto fragLoc = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

	t.endOfData();

	t.startRun(2);

	frag->setSequenceID(1);
	hdr = GetHeader(frag);
	auto fragLoc3 = t.WriteFragmentHeader(hdr);

	std::atomic<bool> endComplete = false;
	std::thread thread{
	    [&] { endComplete = t.endOfData(); }};

	memcpy(fragLoc3, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	usleep(100000);
	BOOST_REQUIRE_EQUAL(endComplete.load(), false);
	t.DoneWritingFragment(hdr);
	thread.join();
	BOOST_REQUIRE_EQUAL(endComplete.load(), true);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

	frag->setSequenceID(2);
	hdr = GetHeader(frag);
	auto fragLoc2 = t.WriteFragmentHeader(hdr);
	BOOST_REQUIRE_EQUAL(fragLoc2, nullptr);

	TLOG(TLVL_INFO) << "Test EndOfData END";
}

BOOST_AUTO_TEST_CASE(TooManyFragments_InterleavedWrites)
{
	TLOG(TLVL_INFO) << "Test TooManyFragments_InterleavedWrites BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 3);
	pset.put("stale_buffer_timeout_usec", 100000);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;

	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	auto hdr = GetHeader(frag);
	auto fragLoc = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 1);

	frag->setFragmentID(1);
	hdr = GetHeader(frag);
	auto fragLoc2 = t.WriteFragmentHeader(hdr);
	frag->setFragmentID(2);
	hdr = GetHeader(frag);
	auto fragLoc3 = t.WriteFragmentHeader(hdr);
	frag->setFragmentID(3);
	hdr = GetHeader(frag);
	auto fragLoc4 = t.WriteFragmentHeader(hdr);
	frag->setFragmentID(4);
	hdr = GetHeader(frag);
	auto fragLoc5 = t.WriteFragmentHeader(hdr);

	memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(fragLoc + frag->size(), fragLoc2);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

	memcpy(fragLoc3, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(fragLoc2 + frag->size(), fragLoc3);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 0);

	memcpy(fragLoc4, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 0);

	memcpy(fragLoc5, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(fragLoc4 + frag->size(), fragLoc5);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

	usleep(1000000);
	{
		frag->setSequenceID(2);
		frag->setFragmentID(0);

		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		BOOST_REQUIRE_EQUAL(t.GetFragmentCount(2), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);
	}
	TLOG(TLVL_INFO) << "Test TooManyFragments_InterleavedWrites END";
}

BOOST_AUTO_TEST_CASE(TooManyFragments_DiscreteWrites)
{
	TLOG(TLVL_INFO) << "Test TooManyFragments_DiscreteWrites BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 3);
	pset.put("stale_buffer_timeout_usec", 100000);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;

	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	auto hdr = GetHeader(frag);
	auto fragLoc = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 1);

	frag->setFragmentID(1);
	hdr = GetHeader(frag);
	auto fragLoc2 = t.WriteFragmentHeader(hdr);

	memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(fragLoc + frag->size(), fragLoc2);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

	frag->setFragmentID(2);
	hdr = GetHeader(frag);
	auto fragLoc3 = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc3, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(fragLoc2 + frag->size(), fragLoc3);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

	frag->setFragmentID(3);
	hdr = GetHeader(frag);
	auto fragLoc4 = t.WriteFragmentHeader(hdr);
#if !ART_SUPPORTS_DUPLICATE_EVENTS
	BOOST_REQUIRE_EQUAL(fragLoc4, t.GetDroppedDataAddress(hdr));
#endif
	memcpy(fragLoc4, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
#if ART_SUPPORTS_DUPLICATE_EVENTS
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);
#else
	BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);
#endif

	usleep(1000000);
	{
		frag->setSequenceID(2);
		frag->setFragmentID(0);

		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetFragmentCount(2), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);
	}
	TLOG(TLVL_INFO) << "Test TooManyFragments_DiscreteWrites END";
}

// dropped_data_ is shared by all receiver threads; concurrent drops/erases used to corrupt the list
// (crash or lost entries). Each thread must always find and consume its own dropped-data entry.
BOOST_AUTO_TEST_CASE(DroppedData_ConcurrentReceivers)
{
	TLOG(TLVL_INFO) << "Test DroppedData_ConcurrentReceivers BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 1);
	pset.put("stale_buffer_timeout_usec", 100000);
	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);

	// Complete sequence ID 1 so that any further fragment for it is dropped
	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	frag->resize(4);
	auto hdr = GetHeader(frag);
	auto fragLoc = t.WriteFragmentHeader(hdr);
	memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
	t.DoneWritingFragment(hdr);
	BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

#if !ART_SUPPORTS_DUPLICATE_EVENTS
	constexpr int n_threads = 8;
	constexpr int n_iterations = 200;
	std::atomic<int> failures{0};
	std::vector<std::thread> threads;
	for (int ii = 0; ii < n_threads; ++ii)
	{
		threads.emplace_back([&t, &failures, ii]() {
			artdaq::Fragment f(1, ii + 1, artdaq::Fragment::FirstUserFragmentType, 0UL);
			f.resize(4);
			auto h = *reinterpret_cast<artdaq::detail::RawFragmentHeader*>(f.headerAddress());  // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
			for (int jj = 0; jj < n_iterations; ++jj)
			{
				auto loc = t.WriteFragmentHeader(h);
				if (loc == nullptr || loc != t.GetDroppedDataAddress(h))
				{
					failures++;
				}
				t.DoneWritingFragment(h);
				// The entry must be consumed by DoneWritingFragment
				if (t.GetDroppedDataAddress(h) != nullptr)
				{
					failures++;
				}
			}
		});
	}
	for (auto& th : threads)
	{
		th.join();
	}
	BOOST_REQUIRE_EQUAL(failures.load(), 0);
#endif
	TLOG(TLVL_INFO) << "Test DroppedData_ConcurrentReceivers END";
}

// SharedMemoryEventManager should print error messages, but consume data for buffers which have timed out
BOOST_AUTO_TEST_CASE(ConsumeDroppedData_Active)
{
	TLOG(TLVL_INFO) << "Test ConsumeDroppedData_Active BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 20);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 2);
	pset.put("stale_buffer_timeout_usec", 100000);

	artdaq::FragmentPtr frag(new artdaq::Fragment(1, 0, artdaq::Fragment::FirstUserFragmentType, 0UL));
	artdaq::FragmentPtr tmpFrag = nullptr;

	frag->resize(4);
	for (auto ii = 0; ii < 4; ++ii)
	{
		*(frag->dataBegin() + ii) = ii;
	}

	artdaq::SharedMemoryEventManager t(pset, pset);
	t.startRun(1);
	{
		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetFragmentCount(1), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 0);
	}
	{
		frag->setSequenceID(2);
		frag->setFragmentID(0);

		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 2);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetFragmentCount(2), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 0);

		frag->setFragmentID(1);
		hdr = GetHeader(frag);
		auto fragLoc2 = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		// BOOST_REQUIRE_EQUAL(t.GetFragmentCount(2), 2);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);
		BOOST_REQUIRE_EQUAL(fragLoc + frag->size(), fragLoc2);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
	}
	{
		frag->setSequenceID(3);
		frag->setFragmentID(0);

		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 2);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetFragmentCount(3), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 1);

		frag->setFragmentID(1);
		hdr = GetHeader(frag);
		auto fragLoc2 = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount(), 0);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 2);
	}

	sleep(1);

	{
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 2);
		frag->setSequenceID(4);
		frag->setFragmentID(1);
		auto hdr = GetHeader(frag);
		auto fragLoc = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount(), 0);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 1);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount() + t.GetArtEventCount(), 3);

		frag->setFragmentID(1);
		hdr = GetHeader(frag);
		auto fragLoc2 = t.WriteFragmentHeader(hdr);
		memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount() + t.GetArtEventCount(), 4);
	}
	{
		frag->setSequenceID(1);
		frag->setFragmentID(1);
		auto hdr = GetHeader(frag);
		auto fragLoc2 = t.WriteFragmentHeader(hdr);
#if !ART_SUPPORTS_DUPLICATE_EVENTS
		BOOST_REQUIRE_EQUAL(fragLoc2, t.GetDroppedDataAddress(hdr));
#endif
		memcpy(fragLoc2, frag->dataBegin(), 4 * sizeof(artdaq::RawDataType));
		t.DoneWritingFragment(hdr);
		BOOST_REQUIRE_EQUAL(t.GetPendingEventCount(), 0);
		// BOOST_REQUIRE_EQUAL(t.GetInactiveEventCount(), 0);
		BOOST_REQUIRE_EQUAL(t.GetOpenEventCount(), 0);
#if ART_SUPPORTS_DUPLICATE_EVENTS
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 5);
#else
		BOOST_REQUIRE_EQUAL(t.GetArtEventCount(), 4);
#endif
	}

	TLOG(TLVL_INFO) << "Test ConsumeDroppedData_Active END";
}

BOOST_AUTO_TEST_CASE(RunNumbers)
{
	TLOG(TLVL_INFO) << "Test RunNumbers BEGIN";
	fhicl::ParameterSet pset;
	pset.put("use_art", false);
	pset.put("init_fragment_count", 0);
	pset.put("buffer_count", 2);
	pset.put("max_event_size_bytes", 1000);
	pset.put("expected_fragments_per_event", 2);
	artdaq::SharedMemoryEventManager t(pset, pset);

	t.startRun(1);
	BOOST_REQUIRE_EQUAL(t.runID(), 1);
	BOOST_REQUIRE_EQUAL(t.GetCurrentSubrun(), 1);
	t.rolloverSubrun(false);
	BOOST_REQUIRE_EQUAL(t.runID(), 1);
	BOOST_REQUIRE_EQUAL(t.GetCurrentSubrun(), 2);
	t.rolloverSubrun(false);
	BOOST_REQUIRE_EQUAL(t.runID(), 1);
	BOOST_REQUIRE_EQUAL(t.GetCurrentSubrun(), 3);

	// Check repeated requests for same subrun
	t.rolloverSubrun(3, 4, false);
	t.rolloverSubrun(4, 4, false);
	t.rolloverSubrun(5, 4, false);

	t.startRun(3);
	BOOST_REQUIRE_EQUAL(t.runID(), 3);
	BOOST_REQUIRE_EQUAL(t.GetCurrentSubrun(), 1);

	artdaq::SharedMemoryEventReceiver r(t.GetKey(), t.GetBroadcastKey());

	t.endRun();

	TLOG(TLVL_INFO) << "Test RunNumbers END";
}

BOOST_AUTO_TEST_SUITE_END()
