#include "TRACE/tracemf.h"  // Pre-empt TRACE/trace.h from Fragment.hh.
#include "artdaq-core/Data/Fragment.hh"

#define TRACE_NAME "TransferWrapper"

#include "artdaq/ArtModules/detail/TransferWrapper.hh"

#include "artdaq-core/Utilities/ExceptionHandler.hh"
#include "artdaq-core/Utilities/TimeUtils.hh"
#include "artdaq/DAQdata/NetMonHeader.hh"
#include "artdaq/ExternalComms/MakeCommanderPlugin.hh"
#include "artdaq/TransferPlugins/MakeTransferPlugin.hh"

#include "art/Utilities/UnixSignalHandlers.h"
#include "cetlib_except/exception.h"
#include "fhiclcpp/ParameterSet.h"

#include <csignal>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <utility>

namespace {                                    // NOLINT
volatile std::sig_atomic_t gSignalStatus = 0;  ///< Stores singal from signal handler

/// art installs its own SIGINT handler after this class is constructed, which replaces signal_handler
/// and only sets art::shutdown_flag: check both, or the receive loop never ends on SIGINT.
bool stopRequested() { return gSignalStatus != 0 || art::shutdown_flag != 0; }
// NOLINTNEXTLINE
}  // namespace

/**
 * \brief Handle a Unix signal
 * \param signal Signal to handle
 */
void signal_handler(int signal)
{
	gSignalStatus = signal;
}

artdaq::TransferWrapper::TransferWrapper(const fhicl::ParameterSet& pset)
    : timeoutInUsecs_(pset.get<std::size_t>("timeoutInUsecs", 100000))
    , last_received_data_()
    , last_report_(std::chrono::steady_clock::now())
    , transfer_(nullptr)
    , commander_(nullptr)
    , pset_(pset)
    , dispatcherHost_(pset.get<std::string>("dispatcherHost", "localhost"))
    , dispatcherPort_(pset.get<std::string>("dispatcherPort", "5266"))
    , serverUrl_(pset.get<std::string>("server_url", "http://" + dispatcherHost_ + ":" + dispatcherPort_ + "/RPC2"))
    , maxEventsBeforeInit_(pset.get<std::size_t>("maxEventsBeforeInit", 5))
    , allowedFragmentTypes_(pset.get<std::vector<int>>("allowedFragmentTypes", {static_cast<int>(artdaq::Fragment::DataFragmentType),
                                                                                static_cast<int>(artdaq::Fragment::InitFragmentType),
                                                                                static_cast<int>(artdaq::Fragment::EndOfRunFragmentType),
                                                                                static_cast<int>(artdaq::Fragment::EndOfSubrunFragmentType),
                                                                                static_cast<int>(artdaq::Fragment::RunDataFragmentType),
                                                                                static_cast<int>(artdaq::Fragment::SubrunDataFragmentType)}))
    , runningStateTimeout_(pset.get<double>("dispatcherConnectTimeout", 0))
    , runningStateInterval_us_(pset.get<size_t>("dispatcherConnectRetryInterval_us", 1000000))
    , quitOnFragmentIntegrityProblem_(pset.get<bool>("quitOnFragmentIntegrityProblem", true))
    , multi_run_mode_(pset.get<bool>("multi_run_mode", false))
    , monitorRegistered_(false)
{
	std::signal(SIGINT, signal_handler);

	try
	{
		if (metricMan)
		{
			metricMan->initialize(pset.get<fhicl::ParameterSet>("metrics", fhicl::ParameterSet()), "Online Monitor");
			metricMan->do_start();
		}
	}
	catch (...)  // NOLINT
	{
		ExceptionHandler(ExceptionHandlerRethrow::no, "TransferWrapper: could not configure metrics");
	}

	// Clamp possible values
	if (runningStateInterval_us_ < 1000)
	{
		TLOG(TLVL_WARNING) << "Invalid value " << runningStateInterval_us_ << " us detected for dispatcherConnectRetryInterval_us. Setting to 1000 us";
		runningStateInterval_us_ = 1000;
	}
	if (runningStateInterval_us_ > 30000000)
	{
		TLOG(TLVL_WARNING) << "Invalid value " << runningStateInterval_us_ << " us detected for dispatcherConnectRetryInterval_us. Setting to 30,000,000 us";
		runningStateInterval_us_ = 30000000;
	}

	fhicl::ParameterSet new_pset(pset);
	if (!new_pset.has_key("server_url"))
	{
		new_pset.put<std::string>("server_url", serverUrl_);
	}

	artdaq::Commandable c;
	commander_ = MakeCommanderPlugin(new_pset, c);
}

artdaq::FragmentPtrs artdaq::TransferWrapper::receiveMessage()
{
	artdaq::FragmentPtrs fragmentPtrs;
	bool receivedFragment = false;
	static bool initialized = false;
	static size_t fragments_received = 0;

	while (!stopRequested())
	{
		receivedFragment = false;
		auto fragmentPtr = std::make_unique<artdaq::Fragment>();

		while (!receivedFragment)
		{
			if (stopRequested())
			{
				TLOG(TLVL_INFO) << "Ctrl-C appears to have been hit";
				return fragmentPtrs;
			}
			if (!monitorRegistered_)
			{
				registerMonitor();
				if (!monitorRegistered_)
				{
					return fragmentPtrs;
				}
			}

			try
			{
				auto result = transfer_->receiveFragment(*fragmentPtr, timeoutInUsecs_);

				if (result >= artdaq::TransferInterface::RECV_SUCCESS)
				{
					receivedFragment = true;
					fragments_received++;

					static size_t cntr = 0;
					++cntr;

					// Report the first 10 events, then every 10th, then every 100th, and so
					// on, so a long run does not put one line per event into the log.
					size_t report_interval = 1;
					while (cntr / report_interval >= 10)
					{
						report_interval *= 10;
					}

					if (cntr % report_interval == 0)
					{
						auto mod = cntr % 10;
						auto suffix = "-th";
						if (mod == 1)
						{
							suffix = "-st";
						}
						if (mod == 2)
						{
							suffix = "-nd";
						}
						if (mod == 3)
						{
							suffix = "-rd";
						}
						TLOG(TLVL_INFO) << "Received " << cntr << suffix << " event, "
						                << "seqID == " << fragmentPtr->sequenceID()
						                << ", type == " << fragmentPtr->typeString();
					}
					last_received_data_ = std::chrono::steady_clock::now();
					continue;
				}
				if (result == artdaq::TransferInterface::DATA_END)
				{
					TLOG(TLVL_ERROR) << "Transfer Plugin disconnected or other unrecoverable error. Shutting down.";
					return fragmentPtrs;
				}
				else
				{
					auto tlvl = TLVL_DEBUG + 33;
					// Warn once when data stops arriving, then once a minute (was every second, e.g. between runs)
					if (artdaq::TimeUtils::GetElapsedTime(last_received_data_) > 1.0 && (last_report_ < last_received_data_ || artdaq::TimeUtils::GetElapsedTime(last_report_) > 60.0))
					{
						tlvl = TLVL_WARNING;
						last_report_ = std::chrono::steady_clock::now();
					}

					auto last_received_milliseconds = artdaq::TimeUtils::GetElapsedTimeMilliseconds(last_received_data_);

					// 02-Jun-2018, KAB: added status/result printout
					// to-do: add another else clause that explicitly checks for RECV_TIMEOUT
					TLOG(tlvl) << "Timeout occurred in call to transfer_->receiveFragmentFrom; will try again"
					           << ", status = " << result << ", last received data " << last_received_milliseconds << " ms ago.";
				}
			}
			catch (...)  // NOLINT
			{
				ExceptionHandler(ExceptionHandlerRethrow::yes,
				                 "Problem receiving data in TransferWrapper::receiveMessage");
			}
		}

		if (fragmentPtr->type() == artdaq::Fragment::EndOfDataFragmentType)
		{
			if (!multi_run_mode_)
			{
				TLOG(TLVL_DEBUG + 32) << "Received shutdown message, returning";
				fragmentPtrs.push_back(std::move(fragmentPtr));
			}
			return fragmentPtrs;
		}

		checkIntegrity(*fragmentPtr);

		if (initialized || fragmentPtr->type() == artdaq::Fragment::InitFragmentType)
		{
			initialized = true;
			fragmentPtrs.push_back(std::move(fragmentPtr));
			break;
		}

		if (fragments_received > maxEventsBeforeInit_)
		{
			TLOG(TLVL_ERROR) << "First " << maxEventsBeforeInit_ << " events received did not include the \"Init\" event containing necessary info for art; exiting...";
			throw cet::exception("TransferWrapper") << "First " << maxEventsBeforeInit_ << " events received did not include the \"Init\" event containing necessary info for art; exiting...";  // NOLINT(cert-err60-cpp)
		}
	}

	return fragmentPtrs;
}  // NOLINT(readability/fn_size)

std::shared_ptr<ArtdaqEvent> artdaq::TransferWrapper::receiveMessages()
{
	std::shared_ptr<ArtdaqEvent> output = std::make_shared<ArtdaqEvent>();

	auto ptrs = receiveMessage();
	for (auto& ptr : ptrs)
	{
		auto fragType = ptr->type();
		auto fragPtr = ptr.release();
		ptr.reset(nullptr);

		if (output->fragments.count(fragType) == 0u)
		{
			output->fragments[fragType] = std::make_unique<artdaq::Fragments>();
		}

		output->fragments[fragType]->emplace_back(std::move(*fragPtr));
	}

	return output;
}

void artdaq::TransferWrapper::checkIntegrity(const artdaq::Fragment& fragment) const
{
	const size_t artdaqheader = artdaq::detail::RawFragmentHeader::num_words() *
	                            sizeof(artdaq::detail::RawFragmentHeader::RawDataType);
	const auto payload = static_cast<size_t>(fragment.dataEndBytes() - fragment.dataBeginBytes());
	const size_t metadata = sizeof(artdaq::NetMonHeader);
	const size_t totalsize = fragment.sizeBytes();

	const auto type = static_cast<size_t>(fragment.type());

	if (totalsize != artdaqheader + metadata + payload)
	{
		std::stringstream errmsg;
		errmsg << "Error: artdaq fragment of type " << fragment.typeString() << ", sequence ID " << fragment.sequenceID() << " has internally inconsistent measures of its size, signalling data corruption: in bytes,"
		       << " total size = " << totalsize << ", artdaq fragment header = " << artdaqheader << ", metadata = " << metadata << ", payload = " << payload;

		TLOG(TLVL_ERROR) << errmsg.str();

		if (quitOnFragmentIntegrityProblem_)
		{
			throw cet::exception("TransferWrapper") << errmsg.str();  // NOLINT(cert-err60-cpp)
		}

		return;
	}

	auto findloc = std::find(allowedFragmentTypes_.begin(), allowedFragmentTypes_.end(), static_cast<int>(type));

	if (findloc == allowedFragmentTypes_.end())
	{
		std::stringstream errmsg;
		errmsg << "Error: artdaq fragment appears to have type "
		       << type << ", not found in the allowed fragment types list";

		TLOG(TLVL_ERROR) << errmsg.str();
		if (quitOnFragmentIntegrityProblem_)
		{
			throw cet::exception("TransferWrapper") << errmsg.str();  // NOLINT(cert-err60-cpp)
		}

		return;
	}
}

void artdaq::TransferWrapper::registerMonitor(bool setup_transfer)
{
	if (setup_transfer)
	{
		try
		{
			transfer_.reset(nullptr);
			transfer_ = MakeTransferPlugin(pset_, "transfer_plugin", TransferInterface::Role::kReceive);
		}
		catch (...)  // NOLINT
		{
			ExceptionHandler(ExceptionHandlerRethrow::yes,
			                 "TransferWrapper: failure in call to MakeTransferPlugin");
		}
	}

	auto start = std::chrono::steady_clock::now();
	auto sts = getDispatcherStatus();
	while (sts != "Running" && (runningStateTimeout_ == 0 || TimeUtils::GetElapsedTime(start) < runningStateTimeout_))
	{
		TLOG(TLVL_DEBUG + 32) << "Dispatcher state: " << sts;
		if (stopRequested())
		{
			TLOG(TLVL_INFO) << "Ctrl-C appears to have been hit";
			return;
		}
		TLOG(TLVL_INFO) << "Waited " << std::fixed << std::setprecision(2) << TimeUtils::GetElapsedTime(start) << " s / " << runningStateTimeout_ << " s for Dispatcher to enter the Running state (state=" << sts << ")";
		usleep(runningStateInterval_us_);
		sts = getDispatcherStatus();
	}
	if (sts != "Running")
	{
		return;
	}

	auto dispatcherConfig = pset_.get<fhicl::ParameterSet>("dispatcher_config");

	int retry = 3;

	while (retry > 0)
	{
		label_ = dispatcherConfig.get<std::string>("unique_label") + "T" + std::to_string(time(nullptr));
		dispatcherConfig.erase("unique_label");
		dispatcherConfig.put<std::string>("unique_label", label_);
		TLOG(TLVL_INFO) << "Attempting to register this monitor (\"" << label_
		                << "\") with the dispatcher aggregator";

		auto status = commander_->send_register_monitor(dispatcherConfig.to_string());

		TLOG(TLVL_INFO) << "Response from dispatcher is \"" << status << "\"";

		if (status == "Success")
		{
			monitorRegistered_ = true;
			break;
		}

		TLOG(TLVL_WARNING) << "Error in TransferWrapper: attempt to register with dispatcher did not result in the \"Success\" response";
		usleep(100000);

		retry--;
	}
}

void artdaq::TransferWrapper::unregisterMonitor(bool force, std::string label)
{
	if (!monitorRegistered_ && !force)
	{
		TLOG(TLVL_WARNING) << "The function to unregister the monitor was called, but the monitor doesn't appear to be registered";
		return;
	}

	if (label == "")
	{
		label = label_;
	}

	auto start_time = std::chrono::steady_clock::now();
	bool waiting = true;
	while (artdaq::TimeUtils::GetElapsedTime(start_time) < 5.0 && waiting)
	{
		std::string sts = getDispatcherStatus();

		if (sts.empty())
			return;

		if (sts == "busy")
		{
			TLOG(TLVL_INFO) << "The Dispatcher returned \"busy\", will wait 0.5s and retry";
			usleep(500000);
			continue;
		}

		if (sts != "Running" && sts != "Ready")
		{
			TLOG(TLVL_WARNING) << "The Dispatcher is not in the Running or Ready state, will not attempt to unregister (state: " << sts << ")";
			return;
		}
		waiting = false;
	}
	if (waiting)
	{
		TLOG(TLVL_WARNING) << "A timeout occurred waiting for the Dispatcher to leave the \"busy\" state, will not attempt to unregister";
		return;
	}

	int retry = 3;
	while (retry > 0)
	{
		TLOG(TLVL_INFO) << "Requesting that this monitor (" << label
		                << ") be unregistered from the dispatcher aggregator";

		auto status = commander_->send_unregister_monitor(label);

		TLOG(TLVL_INFO) << "Response from dispatcher is \"" << status << "\"";

		if (status == "Success")
		{
			break;
		}
		else if (status == "busy")
		{
			TLOG(TLVL_DEBUG + 32) << "The Dispatcher returned \"busy\", will retry in 0.5s";
		}
		else
		{
			TLOG(TLVL_WARNING) << "The Dispatcher returned status " << status << " when attempting to unregister this monitor!";
			// throw cet::exception("TransferWrapper") << "Error in TransferWrapper: attempt to unregister with dispatcher did not result in the \"Success\" response";
		}
		retry--;
		usleep(500000);
	}

	TLOG(TLVL_INFO) << "Successfully unregistered the monitor from the Dispatcher";
	monitorRegistered_ = false;
}

std::string artdaq::TransferWrapper::getDispatcherStatus()
{
	try
	{
		return commander_->send_status();
	}
	catch (std::exception const& ex)
	{
		// Polled while waiting for the Dispatcher: warn once a minute, with the reason
		static std::chrono::steady_clock::time_point last_warning;
		auto tlvl = TLVL_DEBUG + 33;
		if (artdaq::TimeUtils::GetElapsedTime(last_warning) > 60.0)
		{
			tlvl = TLVL_WARNING;
			last_warning = std::chrono::steady_clock::now();
		}
		TLOG(tlvl) << "An exception was thrown trying to collect the Dispatcher's status. Most likely cause is the application is not running: " << ex.what();
		return "";
	}
}

artdaq::TransferWrapper::~TransferWrapper()
{
	if (monitorRegistered_)
	{
		try
		{
			unregisterMonitor();
		}
		catch (...)  // NOLINT
		{
			ExceptionHandler(ExceptionHandlerRethrow::no,
			                 "An exception occurred when trying to unregister monitor during TransferWrapper's destruction");
		}
	}
	artdaq::Globals::CleanUpGlobals();
}
