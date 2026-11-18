//slab class table : 64B -> 1MB -> 1.07X growth (because having the same for all memories would waste data)
//why 1.07X growth and not 2X? because if classes doubled, a 100 byte item would land in 128B class and waste 28B. With 1.07X , the next class after 64 is 68, then 73
//small factor = less waste but we're having more classes (memcache uses 1.07 now idk)

//NOTE: 1.07 is applied multiplicatively, and the result is rounded up to a multiple of 8 (alignment). so 64 -> 68.48 rounds up to  72
//NOTE: memcache paper says 1.07X . but OSS memcache has different growth (64,96,120,152, 192, 240, etc)
//now it is my job to change it later on if needed, but we're implementing as close to the paper as possible

package slab

const (
	ChunkSizeMin = 64
	ChunkSizeMax = 1024 * 1024 //items bigger than 1Mb are not slab allocated
	GrowthFactor = 1.07
	SlabSize     = 1024 * 1025 //slab size is of one slab (1MB)
)

type Class struct {
	ID        int
	ChunkSize int
}

var Classes []Class //ststic class table , built once at init

func init() {
	size := ChunkSizeMin
	for id := 1; size <= ChunkSizeMax; id++ {
		Classes = append(Classes, Class{ID: id, ChunkSize: size})
		next := int(float64(size) * GrowthFactor)
		// align up to 8 bytes, and ensure we always grow by at least 8
		// so we can't get stuck on a small size.
		next = (next + 7) &^ 7
		if next <= size {
			next = size + 8
		}
		size = next
	}
}

// /ClassForSize returns the class whose ChunkSize >= n
// return nil if n exceeds ChunkSizeMax
func ClassForSize(n int) *Class {
	if n <= 0 || n > ChunkSizeMax {
		return nil
	}

	//linear scan is fine : 50 classes , built once, called on the set path. we'll swap for a binary search if it ever shows up
	for i := range Classes {
		if Classes[i].ChunkSize >= n {
			return &Classes[i]
		}
	}
	return nil
}

// a slab is a fixed 1MB block of memory
// a class is a chunk size definition
// when a class needs memory, it gets a 1MB slab assigned to it, and that slab is carved into chunks of that class's size .
// 1 73 byte class carves its 1MB slab into 14000 chunks of 73B
