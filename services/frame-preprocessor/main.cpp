#include "rtsp/pipeline.hpp"
int main() {
    return rtsp::guarded([] { rtsp::run_worker("frame-preprocessor", rtsp::preprocess_frames); });
}
