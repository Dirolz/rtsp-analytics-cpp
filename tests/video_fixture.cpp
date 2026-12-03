#include <iostream>
#include <opencv2/imgcodecs.hpp>
#include <opencv2/imgproc.hpp>
#include <opencv2/videoio.hpp>
int main(int argc, char **argv) {
    if (argc != 2)
        return 2;
    cv::VideoWriter video(argv[1], cv::VideoWriter::fourcc('M', 'J', 'P', 'G'), 10,
                          cv::Size(320, 180));
    if (!video.isOpened())
        return 1;
    for (int i = 0; i < 40; ++i) {
        cv::Mat frame(180, 320, CV_8UC3, cv::Scalar(10, 30, 50));
        // Two identical batches exercise in-batch and persisted hash deduplication.
        cv::putText(frame, std::to_string((i / 2) % 10), cv::Point(30, 100),
                    cv::FONT_HERSHEY_SIMPLEX, 2, cv::Scalar(200, 150, 100), 3);
        video.write(frame);
        if (i == 0)
            cv::imwrite(std::string(argv[1]) + ".jpg", frame);
    }
}
