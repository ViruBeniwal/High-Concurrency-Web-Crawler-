#include <iostream>
#include <string>
#include <vector>
#include <queue>
#include <set>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>

#include <cpr/cpr.h>
#include <gumbo.h>

// --- Shared State ---
// This data is accessed by multiple threads, so it needs protection.
std::queue<std::string> url_queue;
std::set<std::string> visited_urls;
std::mutex mtx; // Mutex to protect the queue and set
std::condition_variable cv; // Condition variable to signal work availability
std::atomic<int> active_threads = 0; // Count of threads currently downloading/parsing
const int MAX_PAGES = 100; // Limit the number of pages to crawl

// --- Helper Function to Extract Links ---
// This function parses HTML content and extracts all href links.
void find_links(GumboNode* node, const std::string& base_url, std::set<std::string>& links) {
    if (node->type != GUMBO_NODE_ELEMENT) return;

    if (node->v.element.tag == GUMBO_TAG_A) {
        GumboAttribute* href = gumbo_get_attribute(&node->v.element.attributes, "href");
        if (href) {
            std::string link = href->value;
            // Basic link processing: handle relative URLs
            if (link.rfind("http", 0) != 0) {
                 if (link[0] == '/') {
                    // Find the base part of the URL (e.g., http://example.com)
                    size_t pos = base_url.find('/', 8); // find '/' after "https://"
                    link = (pos == std::string::npos) ? base_url + link : base_url.substr(0, pos) + link;
                 } else {
                    // Simplistic handling of other relative links
                    link = base_url + "/" + link;
                 }
            }
            links.insert(link);
        }
    }

    GumboVector* children = &node->v.element.children;
    for (unsigned int i = 0; i < children->length; ++i) {
        find_links(static_cast<GumboNode*>(children->data[i]), base_url, links);
    }
}


// --- The Worker Thread Function ---
// This is the function that each thread will execute.
void worker_thread(int id) {
    while (true) {
        std::string url;

        // --- Critical Section: Getting a URL from the queue ---
        {
            std::unique_lock<std::mutex> lock(mtx);
            // Wait until the queue is not empty OR we have crawled enough pages
            cv.wait(lock, []{ return !url_queue.empty() || visited_urls.size() >= MAX_PAGES; });

            // If the work is done, the thread can exit
            if (visited_urls.size() >= MAX_PAGES && url_queue.empty()) {
                return;
            }
            
            // It's possible to wake up and still find the queue empty if another thread took the last item.
            if(url_queue.empty()){
                continue;
            }

            url = url_queue.front();
            url_queue.pop();
        } // Lock is released here

        active_threads++; // Atomically increment the active thread counter

        // --- Network and Parsing Section (Outside the lock) ---
        std::cout << "Thread " << id << " crawling: " << url << std::endl;
        cpr::Response r = cpr::Get(cpr::Url{url}, cpr::Timeout{5000}); // 5-second timeout

        if (r.status_code == 200 && r.header["content-type"].find("text/html") != std::string::npos) {
            GumboOutput* output = gumbo_parse(r.text.c_str());
            std::set<std::string> new_links;
            find_links(output->root, url, new_links);
            gumbo_destroy_output(&kGumboDefaultOptions, output);

            // --- Critical Section: Adding new links to the queue ---
            {
                std::lock_guard<std::mutex> lock(mtx);
                for (const auto& link : new_links) {
                    // If the link is new and we haven't hit our max page limit, add it
                    if (visited_urls.find(link) == visited_urls.end() && visited_urls.size() < MAX_PAGES) {
                        visited_urls.insert(link);
                        url_queue.push(link);
                    }
                }
                // Notify one waiting thread that there is new work available.
                cv.notify_one(); 
            } // Lock is released here
        }

        active_threads--; // Atomically decrement
    }
}

int main() {
    std::string start_url = "https://www.google.com";
    const int NUM_THREADS = 4;

    // Initial setup
    url_queue.push(start_url);
    visited_urls.insert(start_url);

    std::vector<std::thread> threads;
    for (int i = 0; i < NUM_THREADS; ++i) {
        threads.emplace_back(worker_thread, i + 1);
    }
    
    // --- Monitor and Shutdown Logic ---
    while(true) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        std::lock_guard<std::mutex> lock(mtx);
        
        // Shutdown condition: we've hit our page limit AND all active threads have finished their current task.
        if (visited_urls.size() >= MAX_PAGES && active_threads == 0 && url_queue.empty()) {
            std::cout << "--- Max pages reached. Shutting down. ---" << std::endl;
            cv.notify_all(); // Wake up all threads so they can exit
            break;
        }

        // Alternative shutdown: We've run out of links to crawl.
        if (url_queue.empty() && active_threads == 0) {
            std::cout << "--- No more links to crawl. Shutting down. ---" << std::endl;
            cv.notify_all(); // Wake up all threads so they can exit
            break;
        }
    }


    for (auto& t : threads) {
        t.join();
    }

    std::cout << "Crawled " << visited_urls.size() << " unique pages." << std::endl;

    return 0;
}
