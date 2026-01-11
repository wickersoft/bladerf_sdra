#include <errno.h>
#include <signal.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <fcntl.h>

#include "libbladeRF.h"
//#include "thread.h"
#include "devcfg.h"
//#include "conversions.h"
#include "minmax.h"

// sdrangel structs and helpers

enum Device {
    // These are compatible with rtl_tcp
    UNKNOWN = 0,
    RTLSDR_E4000,
    RTLSDR_FC0012,
    RTLSDR_FC0013,
    RTLSDR_FC2580,
    RTLSDR_R820T,       // Used by rsp_tcp
    RTLSDR_R828D,
    // SDRangel extensions that correspond to sample source devices
    AIRSPY = 0x80,
    AIRSPY_HF,
    AUDIO_INPUT,
    BLADE_RF1,
    BLADE_RF2,
    FCD_PRO,
    FCD_PRO_PLUS,
    FILE_INPUT,
    HACK_RF,
    KIWI_SDR,
    LIME_SDR,
    LOCAL_INPUT,
    PERSEUS,
    PLUTO_SDR,
    REMOTE_INPUT,
    REMOTE_TCP_INPUT,
    SDRPLAY_1,
    SDRPLAY_V3_RSP1,
    SDRPLAY_V3_RSP1A,
    SDRPLAY_V3_RSP2,
    SDRPLAY_V3_RSPDUO,
    SDRPLAY_V3_RSPDX,
    SIGMF_FILE_INPUT,
    SOAPY_SDR,
    TEST_SOURCE,
    USRP,
    XTRX
};

enum Command {
    // These are compatbile with osmocom rtl_tcp: https://github.com/osmocom/rtl-sdr/blob/master/src/rtl_tcp.c
    // and Android https://github.com/signalwareltd/rtl_tcp_andro-/blob/master/rtlsdr/src/main/cpp/src/tcp_commands.h
    setCenterFrequency = 0x1,           // rtlsdr_set_center_freq
    setSampleRate = 0x2,                // rtlsdr_set_sample_rate
    setTunerGainMode = 0x3,             // rtlsdr_set_tuner_gain_mode
    setTunerGain = 0x4,                 // rtlsdr_set_tuner_gain
    setFrequencyCorrection = 0x5,       // rtlsdr_set_freq_correction
    setTunerIFGain = 0x6,               // rtlsdr_set_tuner_if_gain - Used by SDRangel to set LNA/VGA/IF gain individually
    setTestMode = 0x7,                  // Not supported by SDRangel
    setAGCMode = 0x8,                   // rtlsdr_set_agc_mode
    setDirectSampling = 0x9,            // rtlsdr_set_direct_sampling
    setOffsetTuning = 0xa,
    setXtalFrequency = 0xb,             // Not supported by SDRangel
    setXtalFrequency2 = 0xc,            // Not supported by SDRangel
    setGainByIndex = 0xd,               // Not supported by SDRangel
    setBiasTee = 0xe,                   // rtlsdr_set_bias_tee (Not supported on Android)
    // These extensions are from rsp_tcp: https://github.com/SDRplay/RSPTCPServer/blob/master/rsp_tcp_api.h
    rspSetAntenna = 0x1f,
    rspSetLNAState = 0x20,
    rspSetIfGainR = 0x21,
    rspSetAGC = 0x22,
    rspSetAGCSetPoint = 0x23,
    rspSetNotch = 0x24,
    rspSetBiasT = 0x25,
    rspSetRefOut = 0x26,
     // These extensions are from librtlsdr rtl_tcp: https://github.com/librtlsdr/librtlsdr/blob/development/include/rtl_tcp.h
    setTunerBandwidth = 0x40,
    // Android extensions https://github.com/signalwareltd/rtl_tcp_andro-/blob/master/rtlsdr/src/main/cpp/src/tcp_commands.h
    androidExit = 0x7e,
    androidGainByPercentage = 0x7f,
    androidEnable16BitSigned = 0x80,    // SDRplay, not RTL SDR
    // These are SDRangel extensions
    setDCOffsetRemoval = 0xc0,
    setIQCorrection = 0xc1,
    setDecimation = 0xc2,               // Device to baseband decimation
    setChannelSampleRate = 0xc3,
    setChannelFreqOffset = 0xc4,
    setChannelGain = 0xc5,
    setSampleBitDepth = 0xc6,           // Bit depth for samples sent over network
    //setAntenna?
    //setLOOffset?
};

//; -> 0x53445241 00000088 00000000 19ED92C0 00 00 00 00 00 00 00 00 00 24 9F 00 00 00 00 00 00 A0 00 A0 00 00 00 00 00 1A B3 F0 00 00 00 00 00 00 00 00 00 00 BB 80 00 00 00 08 00 00 00 00
typedef struct { /* structure size must be multiple of 2 bytes */
	char magic[4];
	uint32_t tuner_type;
	uint32_t unknown_0;
	uint32_t unknown_1;
	uint8_t other_stuff[48];
} dongle_info_t;

struct command{
	unsigned char cmd;
	unsigned int param;
}__attribute__((packed));

// bladerf structs and helpers

#define DEVCFG_DFLT_SAMPLES_PER_BUF 8192







#define SOCKADDR struct sockaddr
#define SOCKET int
#define SOCKET_ERROR -1
#define closesocket close

static SOCKET s;
static pthread_cond_t exit_cond;
static pthread_mutex_t exit_cond_lock;

static pthread_mutex_t ll_mutex;
static pthread_cond_t cond;

struct llist {
	uint8_t *data;
	size_t len;
	uint32_t id;
	struct llist *next;
};

int num_max_samplebufs=10000;
static int do_exit = 0;

static void sighandler(int signum)
{
	fprintf(stderr, "Signal caught, exiting!\n");
	do_exit = 2;
}




struct llist *sample_buf_tail;
struct llist *sample_buf_head;
uint32_t sample_buf_num;
uint32_t server_decimation = 1;
uint8_t do_16to8_compression = 0;

void *thread_sample_reader(void *arg)
{
	struct {
		struct bladerf *device;
		uint8_t channel;
	} params = *((typeof(params) *) arg);

	uint32_t samples_per_buffer = DEVCFG_DFLT_SAMPLES_PER_BUF;

	uint32_t previous_max_num_samplebufs = 0;

    int status = 0;

    int16_t *samples = malloc(2 * sizeof(int16_t) * 1000000);

    bladerf_enable_module(params.device, BLADERF_CHANNEL_RX(0), true);


	uint32_t buf_id = 0;

	while (!do_exit) {
		// Allocate a buffer segment
		struct llist *new_samplebuf = (struct llist*) malloc(sizeof(struct llist));
		new_samplebuf->data = (uint8_t *) malloc(2*sizeof(int16_t) * samples_per_buffer);
		new_samplebuf->id = buf_id++;
		if (!new_samplebuf->data) {
			perror("malloc");
			goto sample_reader_out;
		}

		// Read into buffer segment
		status = bladerf_sync_rx(params.device, (void *) new_samplebuf->data, samples_per_buffer, NULL, 2 * 3000);
		while (status) {
			fprintf(stderr, "bladerf_sync_rx failed with: %s\n",
					bladerf_strerror(status));
			goto sample_reader_out;
		}



		// Apply decimation and 12->8 compression, we might replace this with nearest neighbor
		//uint8_t *compressed_iq = (uint8_t *) new_samplebuf->data;

		//for(int i = 0; i < 2 * samples_per_buffer; i++) {
		//	compressed_iq[i] = ((raw_iq[i] >> 4) + 0x80) & 0xFF;
		//}
		//new_samplebuf->len = 2*sizeof(int8_t) * samples_per_buffer;


		// Apply decimation and 16->8 conversion
		int16_t *raw_iq = (int16_t *) new_samplebuf->data;

		if(do_16to8_compression) {
			uint8_t *compressed_iq = (uint8_t *) new_samplebuf->data;
			for(int i = 0; i < 2 * samples_per_buffer / server_decimation; i+=2) {
				compressed_iq[i] =     ((raw_iq[i * server_decimation] >> 4) + 0x80) & 0xFF;
				compressed_iq[i + 1] = ((raw_iq[i * server_decimation + 1] >> 4) + 0x80) & 0xFF;
			}
			new_samplebuf->len = 2*sizeof(int8_t) * samples_per_buffer / server_decimation;
		} else {
			uint16_t *shifted_iq = (uint16_t *) new_samplebuf->data;
			for(int i = 0; i < 2 * samples_per_buffer / server_decimation; i+=2) {
				shifted_iq[i] =     (raw_iq[i * server_decimation] + 0x800);
				shifted_iq[i + 1] = (raw_iq[i * server_decimation + 1] + 0x800);
			}
			new_samplebuf->len = 2*sizeof(int16_t) * samples_per_buffer / server_decimation;
		}

		new_samplebuf->next = NULL;


		// add the buf to the list for the stream sender
		pthread_mutex_lock(&ll_mutex);
		//printf("adding buf %d\n", new_samplebuf->id);
		if (sample_buf_tail == NULL) {
    		//printf("tail is 0\n");
			if(sample_buf_num) {
				printf("WARNING: Samplebuf list empty, but sample_buf_num is %d. Memory leak!\n", sample_buf_num);
			}
			sample_buf_tail = new_samplebuf;
			sample_buf_head = new_samplebuf;
			if(previous_max_num_samplebufs) {
				//printf("ll now 1\n");
			}
			previous_max_num_samplebufs = 1;
			sample_buf_num = 1;
		} else {

			// ll_buffers is not empty. find length of the linked list , check for overflow, then append

			if(sample_buf_num > num_max_samplebufs) {
				// buffer overrun, close session
				// sighandler(0);
				do_exit = 1;
				goto sample_reader_out;
			}

			//printf("tail is NOT 0 head is %d\n", sample_buf_head->id);

			// Append buf
			sample_buf_head->next = new_samplebuf;
			sample_buf_head = new_samplebuf;
			sample_buf_num++;

			if (sample_buf_num > previous_max_num_samplebufs) {
				//printf("ll+, now %d\n", sample_buf_num);
				previous_max_num_samplebufs = sample_buf_num;
			}
		}

		// notify the other thread, we might replace this with polling?
		pthread_cond_signal(&cond);
		pthread_mutex_unlock(&ll_mutex);
	}

sample_reader_out:
    printf("thread_sample_reader exiting\n");
	bladerf_enable_module(params.device, BLADERF_MODULE_RX, false);

	// free all the sample bufs
	while(sample_buf_tail) {
		struct llist *s = sample_buf_tail;
		sample_buf_tail = sample_buf_tail->next;
		free(s->data);
		free(s);
	}
	free(samples);
    return NULL;
}






static const uint8_t other_stuff_template[48] = {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x24, 0x9F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xA0, 0x00, 0xA0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1A, 0xB3, 0xF0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xBB, 0x80, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00};

static void *thread_stream_sender(void *arg)
{
	dongle_info_t dongle_info;
	struct llist *curelem;
	struct timeval tv= {1,0};
	struct timespec ts;
	struct timeval tp;
	fd_set writefds;
	int r = 0;

	// Send SDRA header
	memset(&dongle_info, 0, sizeof(dongle_info));
	memcpy(&dongle_info.magic, "SDRA", 4);
	dongle_info.tuner_type = htonl(HACK_RF);
	dongle_info.unknown_0 = 0;
	dongle_info.unknown_1 = 0xC092ED19;
	memcpy(dongle_info.other_stuff, other_stuff_template, sizeof(other_stuff_template));

	r = send(s, (const char *)&dongle_info, sizeof(dongle_info), 0);
	if (sizeof(dongle_info) != r) {
		printf("failed to send dongle information\n");
	}



	while(1) {
		if(do_exit) {
			printf("worker socket bye\n");
			goto tcp_exit;
		}

		pthread_mutex_lock(&ll_mutex);

		// Wait for samples to appear in the buffer
		gettimeofday(&tp, NULL);
		ts.tv_sec  = tp.tv_sec+5;
		ts.tv_nsec = tp.tv_usec * 1000;
		r = pthread_cond_timedwait(&cond, &ll_mutex, &ts);
		if(r == ETIMEDOUT) {
			pthread_mutex_unlock(&ll_mutex);
			printf("worker cond timeout\n");
			pthread_exit(NULL);
		}


		// sanity check the list
		if(sample_buf_tail == 0 || sample_buf_num == 0) {
			printf("WARNING: Sample buf empty, but received signal, memory corruption!\n");
			pthread_mutex_unlock(&ll_mutex);
			continue;
		}
		pthread_mutex_unlock(&ll_mutex);

		// walk through the list and yeet out the samples
		while(sample_buf_tail != 0) {
			//printf("yeeting buf %d next %d\n", sample_buf_tail->id, (uint32_t) sample_buf_tail->next);
			// take ownership of the head
			curelem = sample_buf_tail;
			sample_buf_tail = sample_buf_tail->next;
			sample_buf_num--;

			// write out the buffer in as many operations as it takes
			uint32_t bytesleft = curelem->len;
			uint32_t bytessent = 0;
			uint32_t index = 0;
			while(bytesleft > 0) {
				// Block briefly until the socket writefd can be written to, otherwise poll do_exit and try again
				FD_ZERO(&writefds);
				FD_SET(s, &writefds);
				tv.tv_sec = 1;
				tv.tv_usec = 0;
				r = select(s+1, NULL, &writefds, NULL, &tv);

				if(r) {
					bytessent = send(s,  &curelem->data[index], bytesleft, 0);
					if (bytessent == SOCKET_ERROR) {
						perror("worker socket error");
						do_exit = 1;
						goto tcp_exit;
					} else {
						bytesleft -= bytessent;
						index += bytessent;
					}
				}
				if(do_exit) {
					printf("worker socket bye\n");
					goto tcp_exit;
				}
			}
			free(curelem->data);
			free(curelem);
		}
		//printf("consumed bufs\n");
	}

	tcp_exit:
    printf("thread_stream_sender exiting\n");
	closesocket(s); // can this be called on a dead socket?
	pthread_exit(NULL);
}


static void *thread_command_handler(void *arg)
{
	struct {
		struct bladerf *device;
		uint8_t channel;
	} params = *((typeof(params) *) arg);

	struct {
		unsigned char cmd;
		unsigned int param;
	}__attribute__((packed)) cmd = {0, 0};

	uint32_t baseband_sample_rate = 3300000;
	uint32_t channel_sample_rate = 3300000;
	long frequency = 443500000;
	int samp_rate = 2800000;
	uint8_t tuner_gain_enable = 1;


	int left, received;
	fd_set readfds;
	struct timeval tv= {1, 0};
	int r = 0;
	uint64_t freq;

	while(1) {
		left=sizeof(cmd);
		while(left >0) {
			FD_ZERO(&readfds);
			FD_SET(s, &readfds);
			tv.tv_sec = 1;
			tv.tv_usec = 0;
			r = select(s+1, &readfds, NULL, NULL, &tv);
			if(r) {
				received = recv(s, (char*)&cmd+(sizeof(cmd)-left), left, 0);
				if(received == SOCKET_ERROR){
					perror("comm recv socket error");
					do_exit = 1;
					goto command_exit;
				} else if(do_exit){
					printf("do exit\n");
					goto command_exit;
				} else {
					left -= received;
				}
			} else if(do_exit) {
				printf("comm recv bye\n");
				goto command_exit;
			}
		}


		uint32_t param_decoded = ntohl(cmd.param);
		switch(cmd.cmd) {
		case 0x01:
			// Since cmd.param is 32 bits, this only allows
			// setting frequencies up to about 4.3 GHz.
			freq = param_decoded;
			printf("set freq 0G + %lu\n", (uint32_t) freq);
			bladerf_set_frequency(params.device, (bladerf_channel) 0, (bladerf_frequency) freq);
			break;
		case 0x02:
			printf("set BB sample rate %d", param_decoded);
			uint32_t actual;
			bladerf_set_sample_rate(params.device, (bladerf_channel) params.channel, param_decoded, &actual);
			printf(" ..actual %d\n", actual);
			baseband_sample_rate = param_decoded;
			break;
		case 0xc2:
			server_decimation = 1 << (param_decoded <= 6 ? param_decoded : 6);
			printf("set decimation %d\n", server_decimation);
			break;
		case 0xc3:
			channel_sample_rate = param_decoded == 0 ? 3300000 : param_decoded;
			server_decimation = baseband_sample_rate / channel_sample_rate == 0
				? 1
				: baseband_sample_rate / channel_sample_rate;

			printf("set channel sample rate %d (decimation %d)\n", channel_sample_rate, server_decimation);
			break;
		case 0x06:
		case 0xb1:
			param_decoded = (param_decoded & 0xFFFF) / 10;
    		printf("%02x set tuner vga gain %d\n", cmd.cmd, param_decoded);
			//hackrf_set_vga_gain(dev, param_decoded);
			break;
		case 0x04:
		case 0xb2:
			param_decoded = param_decoded / 10;
			printf("set tuner lna gain %d\n", param_decoded);
			//hackrf_set_lna_gain(dev, param_decoded);
			break;
		case 0xb4:
			// Use for setting frequencies above 4.3 GHz.
			freq = ((uint64_t) param_decoded) + 0x100000000L;
			printf("set freq 4G + %u\n", (uint32_t) freq);
			//hackrf_set_freq(dev, freq);
			break;
		case 0x40: //setTunerBandwidth
			//hackrf_set_baseband_filter_bandwidth(dev, param_decoded);
			printf("set BBW %u\n", param_decoded);
		    break;
		case 0x0e: //setBiasTee
		case 0x25: //rspSetBiasT
			//hackrf_set_antenna_enable(dev, (uint8_t) param_decoded);
			printf("set BiasT %u\n", param_decoded);
			break;

		// case 0xCC:
			// channel offset

		case 0xC6:
			if(param_decoded == 8) {
				do_16to8_compression = 1;
			} else {
				do_16to8_compression = 0;
			}

		default:
			printf("[ignored] command %x value %d\n", cmd.cmd, param_decoded);
			break;
		}
		cmd.cmd = 0xff;
	}

command_exit:
    printf("thread_command_handler exiting\n");
	pthread_exit(NULL);
}





int main(int argc, char **argv)
{
	int r;
	char* addr = "0.0.0.0";
	int port = 1234;
	struct sockaddr_in local, remote;
	pthread_attr_t attr;
	struct timeval tv = {1,0};
	struct linger ling = {1,0};
	int listensocket;
	socklen_t rlen;
	fd_set readfds;
	struct sigaction sigact, sigign;
	struct bladerf *device;


	r = bladerf_open(&device, "");
    if (r) {
		fprintf(stderr, "Failed to open bladeRF device\n");
		exit(1);
    } else {
		printf("able to open the device :) handle %08X\n", ((uint32_t) device));
	}



	// get version info to print, just because it looks nice

	struct bladerf_devinfo info;
	r = bladerf_get_devinfo(device, &info);
	if (r) {
		fprintf(stderr, "bladerf_get_devinfo() failed: %d\n", r);
		exit(1);
	}

	struct bladerf_version fw_version, fpga_version;
	r = bladerf_fw_version(device, &fw_version);
	if (r) {
		fprintf(stderr, "bladerf_fw_version() failed: %d\n", r);
		exit(1);
	}

	r = bladerf_fpga_version(device, &fpga_version);
	if (r) {
		fprintf(stderr, "bladerf_fpga_version() failed: %d\n", r);
		exit(1);
	}

	printf("Using bladeRF %s with FX firmware %s, FPGA version %s\n", info.serial, fw_version.describe, fpga_version.describe);




	sigact.sa_handler = sighandler;
	sigemptyset(&sigact.sa_mask);
	sigact.sa_flags = 0;
	sigign.sa_handler = SIG_IGN;
	sigaction(SIGINT, &sigact, NULL);
	sigaction(SIGTERM, &sigact, NULL);
	sigaction(SIGQUIT, &sigact, NULL);
	sigaction(SIGPIPE, &sigign, NULL);

	pthread_mutex_init(&ll_mutex, NULL);
	pthread_cond_init(&cond, NULL);


	// open the listening socket
	memset(&local,0,sizeof(local));
	local.sin_family = AF_INET;
	local.sin_port = htons(port);
	local.sin_addr.s_addr = inet_addr(addr);

	listensocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
	r = 1;
	setsockopt(listensocket, SOL_SOCKET, SO_REUSEADDR, (char *)&r, sizeof(int));
	setsockopt(listensocket, SOL_SOCKET, SO_LINGER, (char *)&ling, sizeof(ling));
	bind(listensocket,(struct sockaddr *)&local,sizeof(local));

	r = fcntl(listensocket, F_GETFL, 0);
	r = fcntl(listensocket, F_SETFL, r | O_NONBLOCK);



	while(1) {
		printf("listening...\n");
		listen(listensocket,1);








		while(1) {
			FD_ZERO(&readfds);
			FD_SET(listensocket, &readfds);
			tv.tv_sec = 1;
			tv.tv_usec = 0;
			r = select(listensocket+1, &readfds, NULL, NULL, &tv);
			if(do_exit >= 2) {
				goto out;
			} else if(r) {
				rlen = sizeof(remote);
				s = accept(listensocket,(struct sockaddr *)&remote, &rlen);
				break;
			}
		}

		setsockopt(s, SOL_SOCKET, SO_LINGER, (char *)&ling, sizeof(ling));

		printf("client accepted!\n");

		uint8_t channel = 0;

		struct devcfg cfg;
		devcfg_init(&cfg);
		cfg.rx_samplerate = 520834;

		// set default numbers


		r = devcfg_apply(device, &cfg);
		if (r) {
			printf("Unable to set devcfg\n");
		} else {
			printf("able to set devcfg :)\n");
		}
		r = devcfg_perform_sync_config(device,
											BLADERF_MODULE_RX,
											BLADERF_FORMAT_SC16_Q11,
											&cfg, true);
		if (r) {
			printf("Unable to set sync config\n");
			// exit
		} else {
			printf("able to set sync config :)\n");
		}

		struct {
			struct bladerf *device;
			uint8_t channel;
		} params = {device, channel};


		pthread_t th_stream_sender, th_sample_reader, th_command_handler;

		pthread_attr_init(&attr);
		pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_JOINABLE);

		// command handler first: sets up the cfg
		r = pthread_create(&th_command_handler, &attr, thread_command_handler, &params);

		// stream sender sends sdra header
		r = pthread_create(&th_stream_sender, &attr, thread_stream_sender, NULL);

		// sample reader enables
		r = pthread_create(&th_sample_reader, &attr, thread_sample_reader, &params);


		pthread_attr_destroy(&attr);

		pthread_join(th_stream_sender, NULL);
		pthread_join(th_command_handler, NULL);
		pthread_join(th_sample_reader, NULL);

		printf("all threads dead..\n");

		if(do_exit >= 2) {
			goto out;
		}

		do_exit = 0;
	}

out:
    printf("main thread exiting\n");
    bladerf_close(device);
	closesocket(s);
	closesocket(listensocket);
	printf("bye!\n");
	return r >= 0 ? r : -r;
}