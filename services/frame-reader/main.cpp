#include "rtsp/pipeline.hpp"
int main() {
    return rtsp::guarded([] { rtsp::run_worker("frame-reader", rtsp::read_frames); });
}
